//! Lowering an intent with its holes in the IR ([`lower_intents_with_holes`]):
//! each row hole becomes a semi- or anti-join with a `HoleRelation` leaf,
//! and a weighted choice becomes one query whose differing operator field
//! is a `Slot::Hole`. No query parameter is left in the result.
//!
//! Each query's text is written with its holes as query parameters
//! (`host IN ($1)`, `count(*) > $2`), lowered to IR, then rewritten:
//! parameter `$n` is found by its number, never by a value. A conjunct
//! comparing with a parameter becomes a join where the conjunct stood:
//! above a `Scan` whose predicates held it, in place of a `Filter`
//! conjunct, or above an `Aggregate` whose `HAVING` held it. The
//! alternatives of a choice are anti-unified: they must be equal
//! everywhere but at slot positions (`TimeRange.range`, `Limit.n`,
//! `Quantile.q`, `TopK.k`), and each position that differs becomes the
//! choice's hole.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use asap_frontend_sil::{Intent, IntentQuery};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{
    ExprSemantics, HoleId, NonASAPOp, Operator, OperatorNode, Predicate, ScalarExpr,
};
use asap_types::workload::{Hole, HoleDomain, HoleSource, HoleValue, WeightedValue};
use serde_json::Value;

use super::{IntentError, IntentRoundQuery, LoweredIntents};
use crate::SqlCatalog;

/// The intents' queries lowered with their holes in the IR (the lowering
/// with holes): row holes as semi- or anti-joins with a `HoleRelation`
/// leaf, operator holes as `Slot::Hole`, and no query parameter anywhere.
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

/// Lower `intents` with their holes in the IR: each query's text with query
/// parameters ([`IntentQuery::text_with_query_parameters`]), its holes'
/// sizes and binders read from `lowered`
/// ([`lower_intents`](super::lower_intents)' output). Hole ids are
/// `{intent}.{variable}` for a row hole and `{query}.c0` for a query's
/// choice (one choice per query). A query that fails to lower is an
/// error; a shape the lowering with holes does not support is listed in
/// `unsupported` with its reason.
pub async fn lower_intents_with_holes(
    intents: &[Intent],
    lowered: &LoweredIntents,
    catalog: &SqlCatalog,
) -> Result<IntentsWithHoles, IntentError> {
    let mut promql = super::promql_lowering_workload(
        lowered
            .workload
            .data_workload
            .as_ref()
            .expect("lower_intents carries the data workload"),
    );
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
                let (text, parameters) = query.text_with_query_parameters();
                let root = super::lower_query_text(query, &text, catalog, &mut promql).await?;
                lowering
                    .written_ids
                    .insert(query.query_id.clone(), written_id.clone());
                lowering.roots.insert(query.query_id.clone(), root.clone());
                roots.push((root, round_query, parameters));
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
    /// Each lowered query's root with query parameters, by its id in
    /// `lower_intents` (`q1`, `q3#0`): a binder's result column names a
    /// hole relation's column and gives its type.
    roots: BTreeMap<String, Rc<OperatorNode>>,
    /// Each lowered query's written query id (`q3` for `q3#0`).
    written_ids: BTreeMap<String, String>,
}

impl Lowering {
    /// The written query `written_id` of intent `intent` from its
    /// alternatives' roots with query parameters (each with the variable
    /// each parameter reads), and the holes it reads, or why it is not
    /// supported.
    fn query_with_holes(
        &self,
        intent: &str,
        written_id: &str,
        alternatives: &[&IntentQuery],
        roots: &[(Rc<OperatorNode>, &IntentRoundQuery, Vec<String>)],
    ) -> Result<(QueryWithHoles, Vec<Hole>), String> {
        let mut holes = Vec::new();
        let mut rewritten = Vec::new();
        for (root, round_query, parameters) in roots {
            let mut variables: Vec<&String> = Vec::new();
            for variable in parameters {
                if !variables.contains(&variable) {
                    variables.push(variable);
                }
            }
            let parameter_types = parameter_types(root);
            let mut row_holes = variables
                .iter()
                .map(|variable| {
                    // Its first parameter's type, which SQL inferred.
                    let first = parameters
                        .iter()
                        .position(|v| v == *variable)
                        .expect("listed");
                    let parameter_type = parameter_types.get(&(first + 1)).cloned();
                    self.row_hole(intent, variable, round_query, parameter_type)
                })
                .collect::<Result<Vec<_>, _>>()?;
            // Parameter `$n`'s hole is `row_holes[hole_of_parameter[n - 1]]`.
            let hole_of_parameter: Vec<usize> = parameters
                .iter()
                .map(|variable| {
                    variables
                        .iter()
                        .position(|v| *v == variable)
                        .expect("listed")
                })
                .collect();
            let mut holes_of_query = QueryRowHoles {
                holes: &mut row_holes,
                hole_of_parameter: &hole_of_parameter,
            };
            let root = rewrite(root, &mut holes_of_query, &mut HashMap::new())?;
            if holds_a_parameter(&root) {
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
                // A named choice is one hole of the intent, whatever query
                // reads it (`ddos.W`); one written in place is the query's.
                let choice = match alternatives[0]
                    .exclusive_choice
                    .as_ref()
                    .and_then(|choice| choice.choice_variable.as_ref())
                {
                    Some(variable) => HoleId::new(format!("{intent}.{variable}")),
                    None => HoleId::new(format!("{written_id}.c0")),
                };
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

    /// The row hole of `$variable` in `round_query`: bound by the binder its
    /// dependency names, of the binder's column's type, else by the asker,
    /// of `parameter_type`, its first parameter's (the type SQL inferred
    /// from the expression it is compared with).
    fn row_hole(
        &self,
        intent: &str,
        variable: &str,
        round_query: &IntentRoundQuery,
        parameter_type: Option<DataType>,
    ) -> Result<RowHole, String> {
        let max_rows = round_query
            .bind_slots
            .iter()
            .find(|slot| slot.variable == variable)
            .expect("each variable a query reads has a bind slot")
            .planned_value_count;
        let binder = match round_query
            .depends_on
            .iter()
            .find(|dependency| dependency.variable == variable)
        {
            Some(dependency) => {
                let written = &self.written_ids[&dependency.upstream_query_id];
                let query_index = self
                    .result
                    .queries
                    .iter()
                    .position(|query| &query.query_id == written)
                    .ok_or_else(|| format!("its binder {written} is not supported"))?;
                let field = &self.roots[&dependency.upstream_query_id].schema.fields
                    [dependency.output_position];
                let data_type = field
                    .plain_dtype()
                    .ok_or_else(|| format!("${variable}'s binder column is not a plain value"))?;
                let heaviest = super::binds_heaviest_values(
                    &self.roots[&dependency.upstream_query_id],
                    dependency.output_position,
                );
                Some((
                    field.name.clone(),
                    data_type.clone(),
                    HoleSource::Upstream {
                        query_index,
                        output_positions: vec![dependency.output_position],
                    },
                    heaviest,
                ))
            }
            None => None,
        };
        let (column, data_type, bound_by, holds_heaviest_values) = match binder {
            Some((column, data_type, source, heaviest)) => {
                (Some(column), data_type, source, heaviest)
            }
            None => (
                None,
                parameter_type.ok_or_else(|| format!("${variable}'s type is not inferred"))?,
                HoleSource::Asker,
                false,
            ),
        };
        Ok(RowHole {
            id: HoleId::new(format!("{intent}.{variable}")),
            data_type,
            column,
            bound_by,
            max_rows,
            holds_heaviest_values,
        })
    }
}

/// A row hole of one query and what declares it. `column` and `data_type`
/// are the binder's result column's name and type; for a hole the asker
/// binds, the name of the column it is first compared with (`None` until
/// then) and its first parameter's type.
struct RowHole {
    id: HoleId,
    data_type: DataType,
    column: Option<String>,
    bound_by: HoleSource,
    max_rows: u64,
    /// Whether the binder's column holds its column's heaviest values
    /// ([`super::binds_heaviest_values`]).
    holds_heaviest_values: bool,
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
                holds_heaviest_values: self.holds_heaviest_values,
            },
            bound_by: self.bound_by.clone(),
        }
    }
}

/// The row holes of one query and the hole each query parameter reads:
/// parameter `$n` reads `holes[hole_of_parameter[n - 1]]`.
struct QueryRowHoles<'a> {
    holes: &'a mut [RowHole],
    hole_of_parameter: &'a [usize],
}

/// `node` with every conjunct comparing with a query parameter of `holes`
/// replaced by a semi- or anti-join with its hole's relation, each shared
/// node rewritten once.
fn rewrite(
    node: &Rc<OperatorNode>,
    holes: &mut QueryRowHoles,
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
            joined(scan, joins, holes.holes)?
        }
        Operator::NonASAP(NonASAPOp::Filter { pred, child }) => {
            let (joins, kept) = split(
                pred.0.conjuncts().into_iter().cloned().collect(),
                &child.schema,
                holes,
            );
            let joined = joined(child, joins, holes.holes)?;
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
            joined(aggregate, joins, holes.holes)?
        }
        // A hole join below a window moves above it, so the window is the
        // one a reader without the hole has too.
        operator @ Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeShift { .. }) => {
            above_hole_joins(operator, node.schema.clone())
        }
        operator => with_schema(operator),
    };
    rewritten.insert(Rc::as_ptr(node), result.clone());
    Ok(result)
}

/// `window` (a `TimeRange` or `TimeShift` of schema `schema`) with the hole
/// joins directly below it moved above it: `TimeRange(Semi(x, H))` is
/// `Semi(TimeRange(x), H)`. A semi- or anti-join with a hole relation only
/// drops rows, by columns the window keeps, and the window only drops or
/// shifts rows by time, so they commute; a join reading the time index
/// stays below.
fn above_hole_joins(window: Operator, schema: Schema) -> Rc<OperatorNode> {
    let child = window.children()[0].clone();
    let Operator::NonASAP(NonASAPOp::Join {
        kind,
        pred,
        left,
        right,
    }) = &child.operator
    else {
        return Rc::new(OperatorNode::with_schema(window, schema));
    };
    let hole_join = matches!(kind, JoinKind::Semi | JoinKind::Anti)
        && matches!(
            right.operator,
            Operator::NonASAP(NonASAPOp::HoleRelation { .. })
        )
        && left
            .schema
            .time_index
            .is_none_or(|time| !pred.0.columns_referenced().contains(&time));
    if !hole_join {
        return Rc::new(OperatorNode::with_schema(window, schema));
    }
    let below = above_hole_joins(window.map_children(|_| left.clone()), schema);
    let joined_schema = below.schema.clone();
    Rc::new(OperatorNode::with_schema(
        Operator::NonASAP(NonASAPOp::Join {
            kind: kind.clone(),
            pred: pred.clone(),
            left: below,
            right: right.clone(),
        }),
        joined_schema,
    ))
}

/// One conjunct comparing with a query parameter, turned into a join: the
/// parameter's hole (by index), the join kind, and the comparison, with
/// the relation's column standing where the parameter stood.
struct HoleJoin {
    hole: usize,
    kind: JoinKind,
    /// The expression compared with the parameter, over the left input.
    compared: ScalarExpr,
    /// The parameter's type: the one SQL inferred from `compared`.
    parameter_type: DataType,
    op: CompareOpKind,
    /// Whether the parameter was the left operand (`$T < bytes`).
    hole_on_left: bool,
}

/// `exprs`, conjuncts over `input`, split into the ones that compare with
/// one query parameter (`col IN ($n)` or `col op $n`), as joins, and the
/// others. `x NOT IN $Y` also keeps `x IS NOT NULL` when `x` may be NULL:
/// SQL drops such a row, which an anti-join on `x = Y.y` would keep.
fn split(
    exprs: Vec<ScalarExpr>,
    input: &Schema,
    holes: &QueryRowHoles,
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

/// The parameter number and the label of a PromQL label value set,
/// `label=~"$n"`: SIL writes a label hole so, and refuses a `=~` matcher
/// on `"$<digits>"` written by the user, so the PromQL lowering's regex
/// match on that text is always a parameter. It reads exact membership of
/// the label's value in the hole's rows, not a regex.
fn promql_label_parameter(expr: &ScalarExpr) -> Option<(usize, &ScalarExpr)> {
    let ScalarExpr::Compare {
        left,
        op: CompareOpKind::Regex,
        right,
        semantics: ExprSemantics::Promql,
    } = expr
    else {
        return None;
    };
    let ScalarExpr::Literal(ScalarValue::Utf8(text)) = right.as_ref() else {
        return None;
    };
    let number = text.strip_prefix('$')?.parse::<usize>().ok()?;
    Some((number, left))
}

/// `expr` as a join when it is `x [NOT] IN ($n)`, `x op $n` (either side)
/// or a PromQL label value set `x=~"$n"`, with `x` holding no parameter;
/// `None` otherwise, which leaves a parameter in the query and the query
/// unsupported.
fn hole_join(expr: &ScalarExpr, holes: &QueryRowHoles) -> Option<HoleJoin> {
    let hole_of = |number: usize| holes.hole_of_parameter.get(number.checked_sub(1)?).copied();
    let parameter = |expr: &ScalarExpr| match expr {
        ScalarExpr::QueryParameter { number, data_type } => {
            Some((hole_of(*number)?, data_type.clone()))
        }
        _ => None,
    };
    let join = |hole, parameter_type, compared: &ScalarExpr, op, kind, hole_on_left| {
        (!expr_holds_a_parameter(compared)).then(|| HoleJoin {
            hole,
            kind,
            compared: compared.clone(),
            parameter_type,
            op,
            hole_on_left,
        })
    };
    if let Some((number, label)) = promql_label_parameter(expr) {
        let hole = hole_of(number)?;
        return join(
            hole,
            DataType::Utf8,
            label,
            CompareOpKind::Eq,
            JoinKind::Semi,
            false,
        );
    }
    match expr {
        ScalarExpr::InList {
            expr: compared,
            list,
            negated,
        } => {
            let [item] = list.as_slice() else {
                return None;
            };
            let (hole, parameter_type) = parameter(item)?;
            let kind = match negated {
                true => JoinKind::Anti,
                false => JoinKind::Semi,
            };
            join(
                hole,
                parameter_type,
                compared,
                CompareOpKind::Eq,
                kind,
                false,
            )
        }
        ScalarExpr::Compare {
            left, op, right, ..
        } => match (parameter(left), parameter(right)) {
            (None, Some((hole, t))) => join(hole, t, left, op.clone(), JoinKind::Semi, false),
            (Some((hole, t)), None) => join(hole, t, right, op.clone(), JoinKind::Semi, true),
            _ => None,
        },
        _ => None,
    }
}

/// `left` under one join per `joins`, innermost first. A hole whose type
/// differs from its parameter's is compared as SQL would: an Int64 side
/// cast to Float64; any other pair is not supported.
fn joined(
    left: Rc<OperatorNode>,
    joins: Vec<HoleJoin>,
    holes: &mut [RowHole],
) -> Result<Rc<OperatorNode>, String> {
    joins.into_iter().try_fold(left, |left, join| {
        let hole = &mut holes[join.hole];
        if hole.column.is_none() {
            hole.column = match &join.compared {
                ScalarExpr::Column(index) => left.schema.fields.get(*index).map(|f| f.name.clone()),
                _ => None,
            };
        }
        let hole_type = hole.data_type.clone();
        let as_float = |expr: ScalarExpr| ScalarExpr::Cast {
            expr: Box::new(expr),
            to: DataType::Float64,
            try_cast: false,
        };
        let relation_column = ScalarExpr::Column(left.schema.fields.len());
        let (compared, relation_column) = match (&join.parameter_type, &hole_type) {
            (a, b) if a == b => (join.compared, relation_column),
            (DataType::Float64, DataType::Int64) => (join.compared, as_float(relation_column)),
            (DataType::Int64, DataType::Float64) => (as_float(join.compared), relation_column),
            (parameter_type, hole_type) => {
                return Err(format!(
                    "hole {} of type {hole_type:?} is compared with an expression of type \
                     {parameter_type:?}",
                    hole.id.0
                ))
            }
        };
        let (lhs, rhs) = match join.hole_on_left {
            true => (relation_column, compared),
            false => (compared, relation_column),
        };
        let schema = left.schema.clone();
        Ok(Rc::new(OperatorNode::with_schema(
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
        )))
    })
}

/// Whether `expr` or one of its sub-expressions is a query parameter (or
/// a PromQL label value set on one).
fn expr_holds_a_parameter(expr: &ScalarExpr) -> bool {
    matches!(expr, ScalarExpr::QueryParameter { .. })
        || promql_label_parameter(expr).is_some()
        || expr.children().into_iter().any(expr_holds_a_parameter)
}

/// The type of each query parameter in `root`'s tree, by number.
fn parameter_types(root: &Rc<OperatorNode>) -> BTreeMap<usize, DataType> {
    let mut types = BTreeMap::new();
    let mut pending: Vec<&ScalarExpr> = super::scalar_exprs_of(root);
    while let Some(expr) = pending.pop() {
        if let ScalarExpr::QueryParameter { number, data_type } = expr {
            types.insert(*number, data_type.clone());
        }
        pending.extend(expr.children());
    }
    types
}

/// Whether any scalar expression in `root`'s tree still holds a query
/// parameter.
fn holds_a_parameter(root: &Rc<OperatorNode>) -> bool {
    super::scalar_exprs_of(root)
        .into_iter()
        .any(expr_holds_a_parameter)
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

#[cfg(test)]
mod tests {
    use asap_types::ir::operator::arguments::Source;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::TimeRangeKind;
    use asap_types::test_support::holes::hole_relation;

    use super::*;

    /// S3. A hole join whose predicate reads the time index (`ts = T.t`)
    /// stays below the window: the window would drop rows the join keeps.
    /// One on another column (`host = Y.host`) moves above it.
    #[test]
    fn a_join_reading_the_time_index_stays_below_the_window() {
        let schema = Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("host", DataType::Utf8, false),
            ],
            0,
            vec![],
        );
        let scan = Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
                source: Source::Table {
                    table_ref: "auth".into(),
                },
                predicates: vec![],
                schema: schema.clone(),
            }))
            .unwrap(),
        );
        for (column, relation, moves) in [
            (0, Field::plain("t", DataType::Timestamp, false), false),
            (1, Field::plain("host", DataType::Utf8, false), true),
        ] {
            let join = Rc::new(
                OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
                    kind: JoinKind::Semi,
                    pred: Predicate(ScalarExpr::Compare {
                        left: Box::new(ScalarExpr::Column(column)),
                        op: CompareOpKind::Eq,
                        right: Box::new(ScalarExpr::Column(2)),
                        semantics: ExprSemantics::Sql,
                    }),
                    left: scan.clone(),
                    right: hole_relation("t.X", &Schema::new(vec![relation])),
                }))
                .unwrap(),
            );
            let window = Operator::NonASAP(NonASAPOp::TimeRange {
                range: asap_types::ir::Slot::Value(Duration::from_secs(600)),
                kind: TimeRangeKind::Range,
                child: join.clone(),
            });
            let lowered = above_hole_joins(window, join.schema.clone());
            let on_top = matches!(lowered.operator, Operator::NonASAP(NonASAPOp::Join { .. }));
            assert_eq!(on_top, moves, "column {column}");
        }
    }
}
