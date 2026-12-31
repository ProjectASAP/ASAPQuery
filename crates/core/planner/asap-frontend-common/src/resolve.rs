//! Resolve a front-end-emitted [`UnresolvedOp`] tree into the unified IR
//! ([`Rc<OperatorNode>`]): a single, shape-preserving, bottom-up walk that
//! binds every [`ColumnRef`] to a positional `ColumnId`.
//!
//! Every structural decision (reduction choice, window folds, heavy-hitter
//! recognition, ...) is the front end's; what is left here is the mechanical,
//! schema-dependent substitution. Children are resolved first; each child
//! becomes an `OperatorNode` whose derived `.schema` is the scope the parent's
//! own references resolve against, so a `JOIN`'s concatenated schema and a
//! cross-series aggregate's frozen-closed output bind to the right positions.
//!
//! Scope boundaries: `Join` / `SetOp` sides and the operators referenced from
//! scalar positions (`scalar(v)`, subqueries) are each bound as a root in
//! their own scope. A `BinaryOp` side is too, but additionally inherits the
//! label names its enclosing scope references (issue ProjectASAP/ASAPPlanner#52): the `job` in
//! `sum by (job)(a or b)` appears in neither side's own matchers.

use asap_types::ir::schema::aggregate_schema::aggregate_output_schema;
use asap_types::ir::Slot;
use std::rc::Rc;

use thiserror::Error;

use asap_types::ir::operator::{AggIntent, GroupKeys, JoinKind, Reduction};
use asap_types::ir::scalar::{resolve_column_ref, ColumnRef, ResolveError};
use asap_types::ir::schema::{ColumnId, Schema};
use asap_types::ir::SchemaDerivationError;
use asap_types::ir::{NonASAPOp, OperatorNode, Predicate, ProjectItem, ScalarExpr, SortKey};

use crate::schema_resolver::{collect_referenced_columns, resolve_schema_with_inherited};
use crate::unresolved::{UnresolvedOp, UnresolvedScalar, UnresolvedSortKey};

/// Errors from resolving an [`UnresolvedOp`] tree.
#[derive(Debug, Error)]
pub enum ResolveDAGError {
    /// A column reference did not resolve against its in-scope schema.
    #[error("column resolution failed: {0}")]
    Resolve(#[from] ResolveError),
    /// Deriving the schema of an already-resolved child failed (needed to
    /// resolve positional column references against it).
    #[error("schema derivation failed: {0}")]
    Schema(#[from] SchemaDerivationError),
}

use crate::canonicalize::canonicalize;

/// The names an operator's parent resolves against: the operator's output
/// schema and, per column, the SQL table or alias that qualifies it (`None`
/// when unqualified; [`Scope::unqualified`]'s empty list qualifies no
/// column). A qualified reference (`f.src`) binds here, while lowering; the
/// IR keeps no qualifier.
#[derive(Clone, Copy)]
struct Scope<'a> {
    schema: &'a Schema,
    qualifiers: &'a [Option<String>],
}

impl<'a> Scope<'a> {
    /// A scope whose columns have no qualifier.
    fn unqualified(schema: &'a Schema) -> Self {
        Self {
            schema,
            qualifiers: &[],
        }
    }

    /// The column `column` names: a qualified name by the column with that
    /// qualifier and name, else by the unique column of that name whose
    /// qualifier is not known (lost through a `Project` without alias or an
    /// aggregate's measures); a column of that name qualified by another
    /// table never matches. Any other name by its unique name.
    fn resolve(&self, column: &ColumnRef) -> Result<ColumnId, ResolveError> {
        let ColumnRef::Qualified { table, name } = column else {
            return resolve_column_ref(column, self.schema);
        };
        let named = |wanted: Option<&str>| {
            self.schema
                .fields
                .iter()
                .enumerate()
                .filter(|(id, field)| field.name == *name && self.qualifier(*id) == wanted)
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        };
        let qualified = named(Some(table.as_str()));
        let candidates = if qualified.is_empty() {
            named(None)
        } else {
            qualified
        };
        match candidates.as_slice() {
            [id] => Ok(*id),
            [] => Err(ResolveError::NotFound {
                name: format!("{table}.{name}"),
                available: self.schema.fields.iter().map(|f| f.name.clone()).collect(),
            }),
            _ => Err(ResolveError::Ambiguous {
                name: format!("{table}.{name}"),
            }),
        }
    }

    fn resolve_all(&self, columns: &[ColumnRef]) -> Result<Vec<ColumnId>, ResolveError> {
        columns.iter().map(|column| self.resolve(column)).collect()
    }

    /// The qualifier of column `column`.
    fn qualifier(&self, column: ColumnId) -> Option<&'a str> {
        self.qualifiers.get(column).and_then(Option::as_deref)
    }
}

/// A resolved operator with the qualifier of each output column: the scope
/// its parent resolves names in.
struct Bound {
    node: Rc<OperatorNode>,
    qualifiers: Vec<Option<String>>,
}

impl Bound {
    /// `node` with `qualifiers`, one per column.
    fn new(node: Rc<OperatorNode>, qualifiers: Vec<Option<String>>) -> Self {
        debug_assert_eq!(
            qualifiers.len(),
            node.schema.fields.len(),
            "one qualifier per column"
        );
        Self { node, qualifiers }
    }

    fn unqualified(node: Rc<OperatorNode>) -> Self {
        let qualifiers = vec![None; node.schema.fields.len()];
        Self::new(node, qualifiers)
    }

    fn scope(&self) -> Scope<'_> {
        Scope {
            schema: &self.node.schema,
            qualifiers: &self.qualifiers,
        }
    }
}

/// Resolve the whole tree rooted at `tree`: bind every `ColumnRef` to a
/// `ColumnId` via the usage-derived schema resolver, then canonicalize the result.
pub fn resolve_root(tree: &UnresolvedOp) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    Ok(resolve_root_with_inherited(tree, &[])?.node)
}

/// [`resolve_root`] with label names inherited from an enclosing scope seeded
/// into the leaf schema (a `BinaryOp` side, a scalar operand's operator).
/// Canonicalizing keeps the root's output columns, so their qualifiers.
fn resolve_root_with_inherited(
    tree: &UnresolvedOp,
    inherited: &[String],
) -> Result<Bound, ResolveDAGError> {
    let usage_derived_schema = resolve_schema_with_inherited(tree, inherited);
    let root = resolve(tree, &usage_derived_schema)?;
    let node = canonicalize(root.node)?;
    node.validate_structure()?;
    Ok(Bound::new(node, root.qualifiers))
}

/// Bind `tree` as a root in its own scope, inheriting from `enclosing` the
/// label names `tree` does not reference itself (issue ProjectASAP/ASAPPlanner#52).
fn resolve_nested_root(
    tree: &UnresolvedOp,
    enclosing: &Schema,
) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    let own = collect_referenced_columns(tree);
    let inherited: Vec<String> = inherited_names(enclosing)
        .into_iter()
        .filter(|n| !own.contains(n))
        .collect();
    Ok(resolve_root_with_inherited(tree, &inherited)?.node)
}

fn node(op: NonASAPOp) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    Ok(OperatorNode::new_shared(
        asap_types::ir::Operator::NonASAP(op),
    )?)
}

/// The generic substitution walk. `usage_derived_schema` is the schema a
/// schemaless `Scan` in this scope binds to. Qualifiers follow the columns:
/// a `Scan` qualifies its columns by its own; an operator that passes
/// columns through, a join and an aggregate's group keys keep them; a
/// `Project` qualifies all its columns by its own or none.
fn resolve(tree: &UnresolvedOp, usage_derived_schema: &Schema) -> Result<Bound, ResolveDAGError> {
    use UnresolvedOp as U;
    let expr = |e: &UnresolvedScalar, scope: Scope| resolve_expr_in(e, scope, usage_derived_schema);
    let pred =
        |p: &UnresolvedScalar, scope: Scope| Ok::<_, ResolveDAGError>(Predicate(expr(p, scope)?));
    let sort_keys = |keys: &[UnresolvedSortKey], scope: Scope| {
        keys.iter()
            .map(|k| {
                Ok::<_, ResolveDAGError>(SortKey {
                    expr: expr(&k.expr, scope)?,
                    ascending: k.ascending,
                    nulls_first: k.nulls_first,
                })
            })
            .collect::<Result<Vec<_>, _>>()
    };
    // A node over a child with the child's columns and `qualifiers`.
    let passing =
        |op: NonASAPOp, qualifiers: Vec<Option<String>>| Ok(Bound::new(node(op)?, qualifiers));
    let unqualified = |op: NonASAPOp| Ok(Bound::unqualified(node(op)?));
    // A PromQL child over an open schema gets an opaque series-identity column.
    let promql_series = |child: &UnresolvedOp| -> Result<Rc<OperatorNode>, ResolveDAGError> {
        let child = resolve(child, usage_derived_schema)?.node;
        if child.schema.closed {
            return Ok(child);
        }
        asap_types::ir::schema::series_identity::with_promql_series_identity(&child)
            .map_err(|e| SchemaDerivationError::InvalidScalarSignature(e.to_string()).into())
    };
    match tree {
        U::Scan {
            source,
            predicates,
            schema,
            qualifier,
        } => {
            let schema = schema
                .clone()
                .unwrap_or_else(|| usage_derived_schema.clone());
            let qualifiers = vec![qualifier.clone(); schema.fields.len()];
            let scope = Scope {
                schema: &schema,
                qualifiers: &qualifiers,
            };
            let predicates = predicates
                .iter()
                .map(|p| pred(&p.0, scope))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Bound::new(
                node(NonASAPOp::Scan {
                    source: source.clone(),
                    predicates,
                    schema,
                })?,
                qualifiers,
            ))
        }

        // Row expressions have no input-column scope.
        U::Values { rows, schema } => {
            let empty = Schema::new(Vec::new());
            let rows = rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|e| expr(e, Scope::unqualified(&empty)))
                        .collect::<Result<Vec<_>, _>>()
                })
                .collect::<Result<Vec<_>, _>>()?;
            unqualified(NonASAPOp::Values {
                rows,
                schema: schema.clone(),
            })
        }

        // A scalar at an operator position has no child scope; in practice a
        // literal, so `usage_derived_schema` is never consulted for a column here.
        U::PromqlScalarOp {
            child,
            scalar,
            op,
            scalar_left,
            return_bool,
        } => {
            let child = promql_series(child)?;
            let scalar = resolve_expr(scalar, &Schema::default())?;
            Ok(Bound::unqualified(lower_scalar_vector(
                child,
                scalar,
                op,
                *scalar_left,
                *return_bool,
            )?))
        }
        U::PromqlMap {
            child,
            sample,
            drop_metric_name,
        } => {
            let child = promql_series(child)?;
            let sample = resolve_expr(sample, &child.schema)?;
            // `timestamp(v)` reads the time, not the sample. The cast keeps
            // every column in place, so `sample` resolves over it too.
            let reads_value = resolve_column_ref(&ColumnRef::SampleValue, &child.schema)
                .is_ok_and(|value| sample.columns_referenced().contains(&value));
            let child = match reads_value {
                true => float64_sample(child)?,
                false => child,
            };
            Ok(Bound::unqualified(project_sample(
                child,
                sample,
                *drop_metric_name,
            )?))
        }
        U::PromqlVectorFromScalar(inner) => unqualified(NonASAPOp::PromqlVectorFromScalar(expr(
            inner,
            Scope::unqualified(usage_derived_schema),
        )?)),

        U::PromqlRelabel { dst, value, child } => {
            let child = resolve(child, usage_derived_schema)?;
            let value = expr(value, child.scope())?;
            unqualified(NonASAPOp::PromqlRelabel {
                dst: dst.clone(),
                value,
                child: float64_sample(child.node)?,
            })
        }

        U::PromqlInfoEnrich { selector, child } => {
            let child = resolve(child, usage_derived_schema)?;
            passing(
                NonASAPOp::PromqlInfoEnrich {
                    selector: selector.clone(),
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::PromqlSeriesSample { by, kind, child } => {
            let child = resolve(child, usage_derived_schema)?;
            let by = resolve_group_keys(by, child.scope())?;
            passing(
                NonASAPOp::PromqlSeriesSample {
                    by,
                    kind: *kind,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::Filter { pred: p, child } => {
            let child = resolve(child, usage_derived_schema)?;
            let pred = pred(&p.0, child.scope())?;
            passing(
                NonASAPOp::Filter {
                    pred,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::Project {
            cols,
            qualifier,
            child,
        } => {
            let child = resolve(child, usage_derived_schema)?;
            let cols = cols
                .iter()
                .map(|item| {
                    Ok::<_, ResolveDAGError>(ProjectItem {
                        alias: item.alias.clone(),
                        expr: expr(&item.expr, child.scope())?,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let qualifiers = vec![qualifier.clone(); cols.len()];
            Ok(Bound::new(
                node(NonASAPOp::Project {
                    cols,
                    child: child.node,
                })?,
                qualifiers,
            ))
        }

        U::Aggregate {
            reduction,
            measures,
            output_names,
            filters,
            having,
            child,
        } => {
            let mut child = resolve(child, usage_derived_schema)?;
            if measures
                .iter()
                .any(|m| matches!(m, AggIntent::HistogramQuantile { .. }))
            {
                child = Bound::unqualified(float64_sample(child.node)?);
            }
            let scope = child.scope();
            let reduction = resolve_reduction(reduction, &child)?;
            let measures = measures
                .iter()
                .map(|m| resolve_agg_intent(m, scope))
                .collect::<Result<Vec<_>, ResolveError>>()?;
            let filters = filters
                .iter()
                .map(|p| p.as_ref().map(|p| pred(&p.0, scope)).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            // A `by` key keeps its qualifier; a per-series reduction keeps
            // its input's columns in place. A top-k emits ranked rows, and a
            // measure that adds label columns (`count_values`, `absent`)
            // breaks the keys-then-measures layout: no column is qualified.
            let out_schema =
                aggregate_output_schema(&child.node.schema, &reduction, &measures, output_names)?;
            let keyed: Option<Vec<Option<String>>> = match &reduction {
                _ if matches!(measures.as_slice(), [AggIntent::TopK { .. }]) => None,
                Reduction::PerEntity => Some(child.qualifiers.clone()),
                Reduction::Reduce(by) if by.is_without() => None,
                Reduction::Reduce(by) => Some(
                    by.keys()
                        .iter()
                        .map(|&key| scope.qualifier(key).map(str::to_owned))
                        .chain(std::iter::repeat_n(None, measures.len()))
                        .collect(),
                ),
            };
            let qualifiers_of = |columns: usize| {
                keyed
                    .clone()
                    .filter(|keyed| keyed.len() == columns)
                    .unwrap_or_else(|| vec![None; columns])
            };
            // HAVING is evaluated over the aggregate's own output.
            let having = having
                .as_ref()
                .map(|h| {
                    pred(
                        &h.0,
                        Scope {
                            schema: &out_schema,
                            qualifiers: &qualifiers_of(out_schema.fields.len()),
                        },
                    )
                })
                .transpose()?;
            let aggregate = node(NonASAPOp::Aggregate {
                reduction: Slot::Value(reduction),
                measures: measures.into_iter().map(Slot::Value).collect(),
                output_names: output_names.clone(),
                filters,
                having,
                child: child.node,
            })?;
            let qualifiers = qualifiers_of(aggregate.schema.fields.len());
            Ok(Bound::new(aggregate, qualifiers))
        }

        U::Dedup { cols, child } => {
            let child = resolve(child, usage_derived_schema)?;
            let cols = child.scope().resolve_all(cols)?;
            passing(
                NonASAPOp::Dedup {
                    cols,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::Concat { children } => {
            let children = children
                .iter()
                .map(|c| resolve(c, usage_derived_schema))
                .collect::<Result<Vec<_>, _>>()?;
            let qualifiers = children
                .first()
                .map_or_else(Vec::new, |first| first.qualifiers.clone());
            Ok(Bound::new(
                node(NonASAPOp::Concat {
                    children: children.into_iter().map(|child| child.node).collect(),
                })?,
                qualifiers,
            ))
        }

        U::Join {
            kind,
            pred: p,
            left,
            right,
        } => {
            // Each branch is bound independently (different leaves / label
            // sets); the predicate sees left ++ right.
            let left = resolve_root_with_inherited(left, &[])?;
            let right = resolve_root_with_inherited(right, &[])?;
            let mut concat = left.node.schema.clone();
            concat
                .fields
                .extend(right.node.schema.fields.iter().cloned());
            let mut qualifiers = left.qualifiers;
            qualifiers.extend(right.qualifiers);
            let pred = pred(
                &p.0,
                Scope {
                    schema: &concat,
                    qualifiers: &qualifiers,
                },
            )?;
            // A semi or anti join outputs the left side's columns.
            if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                qualifiers.truncate(left.node.schema.fields.len());
            }
            Ok(Bound::new(
                node(NonASAPOp::Join {
                    kind: kind.clone(),
                    pred,
                    left: left.node,
                    right: right.node,
                })?,
                qualifiers,
            ))
        }

        U::SetOp {
            kind,
            all,
            left,
            right,
        } => {
            let left = resolve_root_with_inherited(left, &[])?;
            let right = resolve_root_with_inherited(right, &[])?;
            Ok(Bound::new(
                node(NonASAPOp::SetOp {
                    kind: kind.clone(),
                    all: *all,
                    left: left.node,
                    right: right.node,
                })?,
                left.qualifiers,
            ))
        }

        U::Sort {
            keys,
            partition_by,
            child,
        } => {
            let child = resolve(child, usage_derived_schema)?;
            let keys = sort_keys(keys, child.scope())?;
            let partition_by = resolve_group_keys(partition_by, child.scope())?;
            passing(
                NonASAPOp::Sort {
                    keys,
                    partition_by,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::Limit {
            n,
            offset,
            partition_by,
            child,
        } => {
            let child = resolve(child, usage_derived_schema)?;
            let partition_by = resolve_group_keys(partition_by, child.scope())?;
            passing(
                NonASAPOp::Limit {
                    n: n.map(Slot::Value),
                    offset: *offset,
                    partition_by,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::PromqlSubquery {
            range,
            resolution,
            child,
        } => {
            let child = resolve(child, usage_derived_schema)?;
            passing(
                NonASAPOp::PromqlSubquery {
                    range: *range,
                    resolution: *resolution,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::TimeRange { range, kind, child } => {
            let child = resolve(child, usage_derived_schema)?;
            passing(
                NonASAPOp::TimeRange {
                    range: Slot::Value(*range),
                    kind: *kind,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::TimeShift { shift, child } => {
            let child = resolve(child, usage_derived_schema)?;
            passing(
                NonASAPOp::TimeShift {
                    shift: *shift,
                    child: child.node,
                },
                child.qualifiers,
            )
        }

        U::SQLWindowFunc {
            func,
            args,
            partition_by,
            order_by,
            frame,
            output_name,
            child,
        } => {
            let child = resolve(child, usage_derived_schema)?;
            let args = args
                .iter()
                .map(|a| expr(a, child.scope()))
                .collect::<Result<Vec<_>, _>>()?;
            let partition_by = resolve_group_keys(partition_by, child.scope())?;
            let order_by = sort_keys(order_by, child.scope())?;
            // The window function's own column comes last, unqualified.
            let mut qualifiers = child.qualifiers.clone();
            qualifiers.push(None);
            Ok(Bound::new(
                node(NonASAPOp::SQLWindowFunc {
                    func: func.clone(),
                    args,
                    partition_by,
                    order_by,
                    frame: frame.clone(),
                    output_name: output_name.clone(),
                    child: child.node,
                })?,
                qualifiers,
            ))
        }

        U::BinaryOp {
            operator,
            return_bool,
            lhs,
            rhs,
        } => {
            // The two sides may scan different metrics with different label
            // sets, so each resolves against its OWN bound schema — but still
            // sees the label names the enclosing scope references (issue ProjectASAP/ASAPPlanner#52).
            // The inherited set is computed over the whole `BinaryOp`, so one
            // side's own labels are not conjured into the other.
            let own = collect_referenced_columns(tree);
            let inherited: Vec<String> = inherited_names(usage_derived_schema)
                .into_iter()
                .filter(|n| !own.contains(n))
                .collect();
            unqualified(NonASAPOp::BinaryOp {
                operator: operator.clone(),
                return_bool: *return_bool,
                lhs: float64_sample(resolve_root_with_inherited(lhs, &inherited)?.node)?,
                rhs: float64_sample(resolve_root_with_inherited(rhs, &inherited)?.node)?,
            })
        }
    }
}

/// The label names an enclosing scope's schema carries beyond the `(ts,
/// value)` floor.
fn inherited_names(schema: &Schema) -> Vec<String> {
    schema
        .fields
        .iter()
        .filter(|c| c.name != "ts" && c.name != "value")
        .map(|c| c.name.clone())
        .collect()
}

/// Resolve a name-based scalar expression against `schema`. Operators it
/// reads (`scalar(v)`, subqueries) are bound as roots in their own scope,
/// inheriting `schema`'s label names.
pub(crate) fn resolve_expr(
    expr: &UnresolvedScalar,
    schema: &Schema,
) -> Result<ScalarExpr, ResolveDAGError> {
    resolve_expr_in(expr, Scope::unqualified(schema), schema)
}

/// [`resolve_expr`] in `scope`, where the operators the expression reads
/// inherit from `enclosing` (the owning root's usage-derived schema) rather
/// than from the scope's schema.
fn resolve_expr_in(
    expr: &UnresolvedScalar,
    scope: Scope,
    enclosing: &Schema,
) -> Result<ScalarExpr, ResolveDAGError> {
    expr.try_rewrite_parts(
        &mut |column| Ok(scope.resolve(column)?),
        &mut |op| resolve_nested_root(op, enclosing),
        &mut |expr| match expr {
            // A cast to the type its operand already has is the operand:
            // SQL's `ts >= '2026-11-01'` casts the Timestamp column `ts` to
            // DataFusion's nanosecond timestamp, which is the same IR type.
            ScalarExpr::Cast {
                expr: operand,
                to,
                try_cast,
            } => Some(resolve_expr_in(operand, scope, enclosing).map(|operand| {
                if matches!(operand.scalar_type(scope.schema), Ok((dtype, _)) if dtype == *to) {
                    operand
                } else {
                    ScalarExpr::Cast {
                        expr: Box::new(operand),
                        to: to.clone(),
                        try_cast: *try_cast,
                    }
                }
            })),
            _ => None,
        },
    )
}

/// Resolve name-based group keys positionally, preserving `by`/`without`.
fn resolve_group_keys(
    keys: &GroupKeys<ColumnRef>,
    scope: Scope,
) -> Result<GroupKeys<ColumnId>, ResolveError> {
    keys.try_map_keys(&mut |key| scope.resolve(key))
}

/// Resolve PromQL aggregation grouping keys with the language's absent-label
/// semantics (issue ProjectASAP/ASAPPlanner#53): a key not present in the input is dropped rather
/// than rejected when it is provably absent from every row.
///
/// - In a **closed** schema every row carries the key's empty value, so
///   grouping `by` it is the identity partition, and Prometheus omits the
///   (empty) label from the output. This is what makes `sum(sum by (k) (m))
///   by (j)` lower: the inner cross-series aggregate freezes the schema to
///   the closed `[k, sum]`, which provably lacks `j`. A closed schema that
///   carries the series identity proves nothing: in `max without (instance)
///   ((10 * min without (zone) (m)) unless n)` the left side's realized
///   `[$promql_series_identity, min]` has no `instance` column, but its
///   identity has `instance`.
/// - A key that a `without` aggregate below already removed
///   (`removed_below`, see [`labels_removed_by_without`]) is absent from
///   every row, as in Prometheus. As a `without` key it removes nothing:
///   in `sum without (instance) (sum without (instance) (m))` the inner
///   output `[$promql_series_identity, sum]` has no `instance`, and the
///   outer grouping is `without ()`. As a `by` key it is the empty label:
///   `sum by (instance) (sum without (instance) (m))` is `sum by ()`.
///
/// Any other key unresolved over an open schema is still an error: the
/// label may exist at runtime, in the series identity, without a column of
/// its own (the output of `m and n` carries `m`'s labels in its identity
/// only), so it indicates a resolution gap, not an absent label. (SQL is
/// unaffected — its `GROUP BY` resolves through the strict
/// [`resolve_group_keys`], and DataFusion has already validated the columns
/// anyway.)
fn resolve_group_keys_promql(
    keys: &GroupKeys<ColumnRef>,
    scope: Scope,
    removed_below: &[&str],
) -> Result<GroupKeys<ColumnId>, ResolveError> {
    // A closed schema with a series identity column lists only the labels
    // its side of the query named; any other label may be in the identity.
    let provably_absent = scope.schema.closed
        && !scope
            .schema
            .fields
            .iter()
            .any(|field| field.name == asap_types::ir::schema::PROMQL_SERIES_IDENTITY);
    let removed = |key: &ColumnRef| match key {
        ColumnRef::Named(name) | ColumnRef::Qualified { name, .. } => {
            removed_below.contains(&name.as_str())
        }
        ColumnRef::SampleValue | ColumnRef::Wildcard => false,
    };
    let ids = keys
        .keys()
        .iter()
        .filter_map(|key| match scope.resolve(key) {
            Err(ResolveError::NotFound { .. }) if provably_absent || removed(key) => None,
            other => Some(other),
        })
        .collect::<Result<_, _>>()?;
    Ok(if keys.is_without() {
        GroupKeys::without(ids)
    } else {
        GroupKeys::by(ids)
    })
}

/// The labels removed from every series of `input` by a `without`
/// aggregate: the ones it excludes, seen through the filters and
/// projections above it that keep every label. `sum without (instance)
/// (m)` and `sum without (instance) (m) > 1` remove `instance`; any other
/// operator, none.
fn labels_removed_by_without(input: &OperatorNode) -> Vec<&str> {
    match input.non_asap() {
        Some(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::Reduce(keys)),
            child,
            ..
        }) if keys.is_without() => keys
            .keys()
            .iter()
            .filter_map(|&key| child.schema.fields.get(key))
            .map(|field| field.name.as_str())
            .collect(),
        Some(NonASAPOp::Filter { child, .. }) => labels_removed_by_without(child),
        // `10 * x` and `abs(x)` project every column of `x` (less
        // `__name__`) under its name.
        Some(NonASAPOp::Project { child, .. })
            if child.schema.fields.iter().all(|field| {
                field.name == "__name__"
                    || input
                        .schema
                        .fields
                        .iter()
                        .any(|kept| kept.name == field.name)
            }) =>
        {
            labels_removed_by_without(child)
        }
        _ => Vec::new(),
    }
}

/// Resolve a name-based reduction over `input`. Uses
/// [`resolve_group_keys_promql`] rather than the strict
/// [`resolve_group_keys`]: a key provably absent from every row is dropped
/// rather than rejected — `sum(sum by (group) (m)) by (job)` (issue ProjectASAP/ASAPPlanner#53).
/// SQL `GROUP BY` keys are always present, so the lenient path is a no-op
/// difference there.
fn resolve_reduction(
    reduction: &Reduction<ColumnRef>,
    input: &Bound,
) -> Result<Reduction<ColumnId>, ResolveError> {
    Ok(match reduction {
        Reduction::Reduce(keys) => Reduction::Reduce(resolve_group_keys_promql(
            keys,
            input.scope(),
            &labels_removed_by_without(&input.node),
        )?),
        Reduction::PerEntity => Reduction::PerEntity,
    })
}

fn resolve_agg_intent(
    intent: &AggIntent<ColumnRef>,
    scope: Scope,
) -> Result<AggIntent<ColumnId>, ResolveError> {
    intent.try_map_cols(&mut |column| scope.resolve(column))
}

/// Resolve a standalone scalar in an empty column scope; plan reads retain their own scope.
pub fn resolve_scalar_root(tree: &UnresolvedScalar) -> Result<ScalarExpr, ResolveDAGError> {
    let resolved = resolve_expr(tree, &Schema::default())?;
    resolved.scalar_type(&Schema::default())?;
    Ok(resolved)
}

fn lower_scalar_vector(
    child: Rc<OperatorNode>,
    scalar: ScalarExpr,
    op: &asap_types::ir::operator::BinaryOpKind,
    scalar_left: bool,
    return_bool: bool,
) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    use asap_types::ir::operator::BinaryOpKind;
    use asap_types::ir::scalar::ScalarValue;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::ExprSemantics;
    let value = child
        .schema
        .column_id("value")
        .or_else(|| {
            child
                .schema
                .fields
                .iter()
                .enumerate()
                .filter(|(i, f)| {
                    Some(*i) != child.schema.time_index
                        && matches!(f.plain_dtype(), Some(DataType::Float64 | DataType::Int64))
                })
                .map(|(i, _)| i)
                .next_back()
        })
        .ok_or_else(|| {
            SchemaDerivationError::InvalidScalarSignature("vector has no numeric sample".into())
        })?;
    let sample = ScalarExpr::Column(value);
    let (left, right) = if scalar_left {
        (scalar, sample)
    } else {
        (sample, scalar)
    };
    let semantics = ExprSemantics::Promql;
    let return_bool = return_bool || matches!(op, BinaryOpKind::CompareBool(_));
    let computed = match op {
        BinaryOpKind::Arithmetic(op) => ScalarExpr::Arithmetic {
            op: op.clone(),
            left: Box::new(left),
            right: Box::new(right),
            semantics,
        },
        BinaryOpKind::Compare(op) | BinaryOpKind::CompareBool(op) => {
            let predicate = ScalarExpr::Compare {
                op: op.clone(),
                left: Box::new(left),
                right: Box::new(right),
                semantics,
            };
            if !return_bool {
                return node(NonASAPOp::Filter {
                    child,
                    pred: Predicate(predicate),
                });
            }
            ScalarExpr::Case {
                operand: None,
                branches: vec![(predicate, ScalarExpr::Literal(ScalarValue::Float64(1.0)))],
                else_expr: Some(Box::new(ScalarExpr::Literal(ScalarValue::Float64(0.0)))),
            }
        }
        BinaryOpKind::Set(_) => {
            return Err(SchemaDerivationError::InvalidScalarSignature(
                "set operators require two vectors".into(),
            )
            .into())
        }
    };
    project_sample(child, computed, true)
}

/// `child` with its PromQL sample converted to Float64 when it is Int64, a
/// count's (`count by (job) (m)`): a vector binary operator, a relabel, a
/// math function and `histogram_quantile` compute on a Float64 sample, as
/// every PromQL sample is. Any other child, or one without a sample
/// column, is returned as is. A child over an open schema (`count without
/// (instance) (m)`) first gets its series identity, so the cast keeps the
/// series' labels.
fn float64_sample(child: Rc<OperatorNode>) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    use asap_types::ir::schema::DataType;
    let Ok(value) = resolve_column_ref(&ColumnRef::SampleValue, &child.schema) else {
        return Ok(child);
    };
    if child.schema.fields[value].plain_dtype() != Some(&DataType::Int64) {
        return Ok(child);
    }
    let child = match child.schema.closed {
        true => child,
        false => asap_types::ir::schema::series_identity::with_promql_series_identity(&child)
            .map_err(|e| SchemaDerivationError::InvalidScalarSignature(e.to_string()))?,
    };
    let value = resolve_column_ref(&ColumnRef::SampleValue, &child.schema)?;
    let cast = ScalarExpr::Cast {
        to: DataType::Float64,
        try_cast: false,
        expr: Box::new(ScalarExpr::Column(value)),
    };
    project_sample(child, cast, false)
}

fn project_sample(
    child: Rc<OperatorNode>,
    computed: ScalarExpr,
    drop_metric_name: bool,
) -> Result<Rc<OperatorNode>, ResolveDAGError> {
    let value = asap_types::ir::scalar::column_resolution::resolve_column_ref(
        &ColumnRef::SampleValue,
        &child.schema,
    )?;
    let cols = child
        .schema
        .fields
        .iter()
        .enumerate()
        .filter(|(_, f)| !drop_metric_name || f.name != "__name__")
        .map(|(i, f)| {
            let expr = if i == value {
                computed.clone()
            } else if drop_metric_name && f.name == asap_types::ir::schema::PROMQL_SERIES_IDENTITY {
                ScalarExpr::FunctionCall {
                    name: "promql_drop_metric_name".into(),
                    args: vec![ScalarExpr::Column(i)],
                }
            } else {
                ScalarExpr::Column(i)
            };
            ProjectItem {
                alias: Some(f.name.clone()),
                expr,
            }
        })
        .collect();
    node(NonASAPOp::Project { child, cols })
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::ir::operator::{
        BinaryOpKind, JoinKind, PromQLVectorSetOpKind, Source, VectorMatch,
    };
    use asap_types::ir::scalar::Predicate;

    use asap_types::ir::scalar::{CompareOpKind, ScalarValue};
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::ir::BinaryOperator;
    use asap_types::ir::ExprSemantics;

    fn scan(metric: &str) -> UnresolvedOp {
        UnresolvedOp::Scan {
            source: Source::TimeSeries {
                metric: metric.into(),
            },
            predicates: vec![],
            schema: None,
            qualifier: None,
        }
    }

    fn named(n: &str) -> UnresolvedScalar {
        UnresolvedScalar::Column(ColumnRef::Named(n.into()))
    }

    fn qualified(table: &str, name: &str) -> ColumnRef {
        ColumnRef::Qualified {
            table: table.into(),
            name: name.into(),
        }
    }

    /// A qualified name binds the column of that qualifier; a column of that
    /// name qualified by another table never matches, so `x.src` over
    /// `[u.src]` is an error, not `u.src`; a column whose qualifier is not
    /// known matches by its unique name.
    #[test]
    fn a_qualified_name_never_binds_another_tables_column() {
        let schema = Schema::new(vec![
            Field::plain("src", DataType::Utf8, false),
            Field::plain("src", DataType::Utf8, false),
            Field::plain("dst", DataType::Utf8, false),
        ]);
        let qualifiers = [Some("f".to_string()), Some("u".to_string()), None];
        let scope = Scope {
            schema: &schema,
            qualifiers: &qualifiers,
        };
        assert_eq!(scope.resolve(&qualified("u", "src")), Ok(1));
        assert!(matches!(
            scope.resolve(&qualified("x", "src")),
            Err(ResolveError::NotFound { .. })
        ));
        assert_eq!(scope.resolve(&qualified("f", "dst")), Ok(2));
        // Before, a unique name matched whatever its qualifier.
        let users = Schema::new(vec![Field::plain("src", DataType::Utf8, false)]);
        let users_scope = Scope {
            schema: &users,
            qualifiers: &[Some("u".to_string())],
        };
        assert!(matches!(
            users_scope.resolve(&qualified("f", "src")),
            Err(ResolveError::NotFound { .. })
        ));
    }

    fn eq_lit(col: UnresolvedScalar, v: &str) -> UnresolvedScalar {
        UnresolvedScalar::Compare {
            left: Box::new(col),
            op: CompareOpKind::Eq,
            right: Box::new(UnresolvedScalar::Literal(ScalarValue::Utf8(v.into()))),
            semantics: ExprSemantics::Promql,
        }
    }

    fn binary(kind: BinaryOpKind, vector_match: Option<VectorMatch>) -> BinaryOperator {
        BinaryOperator {
            checked_relative_division: false,
            checked_finite_division: false,
            kind,
            vector_match,
        }
    }

    // Both sides resolve with qualifiers; an unknown right input is an error.
    #[test]
    fn resolve_pearson_corr_inputs() {
        let schema = Schema::new(vec![
            Field::plain("x", DataType::Float64, true),
            Field::plain("x", DataType::Float64, true),
        ]);
        let qualifiers = [Some("a".to_string()), Some("b".to_string())];
        let scope = Scope {
            schema: &schema,
            qualifiers: &qualifiers,
        };
        let intent = AggIntent::PearsonCorr {
            left: ColumnRef::Qualified {
                table: "a".into(),
                name: "x".into(),
            },
            right: ColumnRef::Qualified {
                table: "b".into(),
                name: "x".into(),
            },
        };
        assert_eq!(
            resolve_agg_intent(&intent, scope).unwrap(),
            AggIntent::PearsonCorr { left: 0, right: 1 }
        );
        let missing = AggIntent::PearsonCorr {
            left: ColumnRef::Qualified {
                table: "a".into(),
                name: "x".into(),
            },
            right: ColumnRef::Named("missing".into()),
        };
        assert!(resolve_agg_intent(&missing, scope).is_err());
    }

    // Every leg resolves independently, qualifiers included; one unknown leg
    // fails rather than silently shortening the tuple.
    #[test]
    fn resolve_distinct_tuple_columns() {
        let schema = Schema::new(vec![
            Field::plain("k", DataType::Int64, true),
            Field::plain("k", DataType::Int64, true),
        ]);
        let qualifiers = [Some("a".to_string()), Some("b".to_string())];
        let scope = Scope {
            schema: &schema,
            qualifiers: &qualifiers,
        };
        let qualified = |table: &str| ColumnRef::Qualified {
            table: table.into(),
            name: "k".into(),
        };
        let intent = AggIntent::Cardinality {
            cols: vec![qualified("b"), qualified("a")],
        };
        assert_eq!(
            resolve_agg_intent(&intent, scope).unwrap(),
            AggIntent::Cardinality { cols: vec![1, 0] }
        );
        let missing = AggIntent::Cardinality {
            cols: vec![qualified("a"), ColumnRef::Named("missing".into())],
        };
        assert!(resolve_agg_intent(&missing, scope).is_err());
    }

    // `<vector> > <scalar>`: the bridged literal comes through unchanged, the
    // vector side binds positionally, the `VectorMatch` survives untouched, and
    // the node's schema follows the vector side.
    #[test]
    fn scalar_comparison_preserves_vector_values_and_labels() {
        let unresolved = UnresolvedOp::PromqlScalarOp {
            child: Rc::new(scan("up")),
            scalar: UnresolvedScalar::Literal(ScalarValue::Float64(1.0)),
            op: BinaryOpKind::Compare(CompareOpKind::Gt),
            scalar_left: true,
            return_bool: false,
        };
        let resolved = resolve_root(&unresolved).unwrap();
        let NonASAPOp::Filter {
            child,
            pred: Predicate(ScalarExpr::Compare { left, right, .. }),
        } = resolved.expect_non_asap()
        else {
            panic!("expected Filter")
        };
        assert_eq!(**left, ScalarExpr::literal_f64(1.0));
        assert_eq!(
            **right,
            ScalarExpr::Column(child.schema.column_id("value").unwrap())
        );
        assert_eq!(resolved.schema, child.schema);
        assert!(resolved.schema.has_promql_series_identity());
    }

    // `sum by (job)(a or b)`: each `BinaryOp` side binds in its own scope but
    // inherits the enclosing aggregate's group key (issue ProjectASAP/ASAPPlanner#52).
    #[test]
    fn binary_op_sides_inherit_enclosing_group_keys() {
        let unresolved = UnresolvedOp::Aggregate {
            reduction: Reduction::by(vec![ColumnRef::Named("job".into())]),
            measures: vec![AggIntent::Sum { col: None }],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: Rc::new(UnresolvedOp::BinaryOp {
                operator: binary(BinaryOpKind::Set(PromQLVectorSetOpKind::Or), None),
                return_bool: false,
                lhs: Rc::new(scan("a")),
                rhs: Rc::new(scan("b")),
            }),
        };
        let resolved = resolve_root(&unresolved).expect("resolves");
        let NonASAPOp::Aggregate {
            reduction, child, ..
        } = resolved.expect_non_asap()
        else {
            panic!("expected Aggregate");
        };
        let NonASAPOp::BinaryOp { lhs, rhs, .. } = child.expect_non_asap() else {
            panic!("expected BinaryOp");
        };
        let job = lhs.schema.column_id("job").expect("lhs sees job");
        assert_eq!(rhs.schema.column_id("job"), Some(job));
        assert_eq!(reduction.expect_value().expect_reduce().keys(), &[job]);
        assert_eq!(resolved.schema.fields[0].name, "job");
    }

    // HAVING binds against the aggregate's output, not its input.
    #[test]
    fn having_resolves_against_aggregate_output() {
        let input = Schema::new(vec![
            Field::plain("k", DataType::Utf8, false),
            Field::plain("v", DataType::Float64, false),
        ]);
        let unresolved = UnresolvedOp::Aggregate {
            reduction: Reduction::by(vec![ColumnRef::Named("k".into())]),
            measures: vec![AggIntent::Sum {
                col: Some(ColumnRef::Named("v".into())),
            }],
            output_names: vec!["total".into()],
            filters: vec![],
            having: Some(Predicate(UnresolvedScalar::Compare {
                left: Box::new(named("total")),
                op: CompareOpKind::Gt,
                right: Box::new(UnresolvedScalar::Literal(ScalarValue::Float64(1.0))),
                semantics: ExprSemantics::Sql,
            })),
            child: Rc::new(UnresolvedOp::Scan {
                source: Source::Table {
                    table_ref: "t".into(),
                },
                predicates: vec![],
                schema: Some(input),
                qualifier: None,
            }),
        };
        let resolved = resolve_root(&unresolved).expect("resolves");
        let NonASAPOp::Aggregate {
            having: Some(Predicate(ScalarExpr::Compare { left, .. })),
            ..
        } = resolved.expect_non_asap()
        else {
            panic!("expected Aggregate with HAVING");
        };
        assert_eq!(**left, ScalarExpr::Column(1));
        assert_eq!(resolved.schema.fields[1].name, "total");
    }

    // A join predicate binds against left ++ right; a qualified reference
    // picks the right side even when both inputs share the column name.
    #[test]
    fn join_predicate_resolves_against_left_then_right() {
        let side = |table: &str| UnresolvedOp::Scan {
            source: Source::Table {
                table_ref: table.into(),
            },
            predicates: vec![],
            schema: Some(Schema::new(vec![Field::plain("k", DataType::Int64, false)])),
            qualifier: Some(table.into()),
        };
        let qualified = |table: &str| {
            UnresolvedScalar::Column(ColumnRef::Qualified {
                table: table.into(),
                name: "k".into(),
            })
        };
        let unresolved = UnresolvedOp::Join {
            kind: JoinKind::Inner,
            pred: Predicate(UnresolvedScalar::Compare {
                left: Box::new(qualified("b")),
                op: CompareOpKind::Eq,
                right: Box::new(qualified("a")),
                semantics: ExprSemantics::Sql,
            }),
            left: Rc::new(side("a")),
            right: Rc::new(side("b")),
        };
        let resolved = resolve_root(&unresolved).expect("resolves");
        let NonASAPOp::Join {
            pred: Predicate(ScalarExpr::Compare { left, right, .. }),
            ..
        } = resolved.expect_non_asap()
        else {
            panic!("expected Join");
        };
        assert_eq!(**left, ScalarExpr::Column(1));
        assert_eq!(**right, ScalarExpr::Column(0));
    }

    // `m * scalar(x{a="1"})`: the operator inside the scalar operand is bound
    // as a root in its own scope — its matcher label seeds its own leaf, not
    // the vector side's.
    #[test]
    fn scalar_from_vector_operand_binds_in_its_own_scope() {
        let x = UnresolvedOp::Scan {
            source: Source::TimeSeries { metric: "x".into() },
            predicates: vec![Predicate(eq_lit(named("a"), "1"))],
            schema: None,
            qualifier: None,
        };
        let unresolved = UnresolvedOp::PromqlScalarOp {
            child: Rc::new(scan("m")),
            scalar: UnresolvedScalar::PromqlScalarFromVector(Rc::new(x)),
            op: BinaryOpKind::Arithmetic(asap_types::ir::scalar::ArithmeticOpKind::Mul),
            scalar_left: false,
            return_bool: false,
        };
        let resolved = resolve_root(&unresolved).unwrap();
        let NonASAPOp::Project {
            child: lhs, cols, ..
        } = resolved.expect_non_asap()
        else {
            panic!("expected Project")
        };
        assert!(lhs.schema.column_id("a").is_none());
        let ScalarExpr::Arithmetic { right, .. } = &cols[1].expr else {
            panic!("expected arithmetic")
        };
        let ScalarExpr::PromqlScalarFromVector(inner) = right.as_ref() else {
            panic!("expected scalar(v)")
        };
        let a = inner
            .schema
            .column_id("a")
            .expect("own matcher label seeded");
        let NonASAPOp::Scan { predicates, .. } = inner.expect_non_asap() else {
            panic!("expected Scan");
        };
        let Predicate(ScalarExpr::Compare { left, .. }) = &predicates[0] else {
            panic!("expected Compare");
        };
        assert_eq!(**left, ScalarExpr::Column(a));
        assert_eq!(resolved.schema.fields.len(), lhs.schema.fields.len());
    }

    // PromQL grouping drops a key provably absent from a closed input (ProjectASAP/ASAPPlanner#53):
    // `sum(sum by (group)(m)) by (job)`.
    #[test]
    fn nested_aggregate_drops_absent_promql_group_key() {
        let inner = UnresolvedOp::Aggregate {
            reduction: Reduction::by(vec![ColumnRef::Named("group".into())]),
            measures: vec![AggIntent::Sum { col: None }],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: Rc::new(scan("m")),
        };
        let outer = UnresolvedOp::Aggregate {
            reduction: Reduction::by(vec![ColumnRef::Named("job".into())]),
            measures: vec![AggIntent::Sum { col: None }],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: Rc::new(inner),
        };
        let resolved = resolve_root(&outer).expect("resolves");
        let NonASAPOp::Aggregate { reduction, .. } = resolved.expect_non_asap() else {
            panic!("expected Aggregate");
        };
        assert!(reduction.expect_value().expect_reduce().keys().is_empty());
    }

    /// The conventional PromQL leaf shape: `(ts: Timestamp, value: Float64)`.
    fn ts_value_schema() -> Schema {
        Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            Vec::new(),
        )
    }

    #[test]
    fn group_keys_promql_drops_absent_key_in_closed_schema() {
        // The output of a nested cross-series aggregate: closed `[group, sum]`.
        // `by (job)` — `job` is provably absent → dropped, not rejected (ProjectASAP/ASAPPlanner#53).
        let s = Schema {
            fields: vec![
                Field::plain("group", DataType::Utf8, true),
                Field::plain("sum", DataType::Float64, false),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: true,
        };
        let job = || ColumnRef::Named("job".into());
        assert_eq!(
            resolve_group_keys_promql(&GroupKeys::by(vec![job()]), Scope::unqualified(&s), &[]),
            Ok(GroupKeys::by(vec![]))
        );
        // Present keys still resolve positionally; absent ones drop around them.
        assert_eq!(
            resolve_group_keys_promql(
                &GroupKeys::by(vec![job(), ColumnRef::Named("group".into())]),
                Scope::unqualified(&s),
                &[]
            ),
            Ok(GroupKeys::by(vec![0]))
        );
    }

    #[test]
    fn group_keys_promql_keeps_an_absent_key_of_a_closed_identity_schema() {
        // A realized side of a binary operator: closed, but its labels live in
        // the identity, so `instance` may be there. Not dropped.
        let s = Schema {
            fields: vec![
                Field::plain(
                    asap_types::ir::schema::PROMQL_SERIES_IDENTITY,
                    DataType::Utf8,
                    false,
                ),
                Field::plain("min", DataType::Float64, false),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: true,
        };
        let instance = || ColumnRef::Named("instance".into());
        for keys in [
            GroupKeys::by(vec![instance()]),
            GroupKeys::without(vec![instance()]),
        ] {
            assert!(matches!(
                resolve_group_keys_promql(&keys, Scope::unqualified(&s), &[]),
                Err(ResolveError::NotFound { .. })
            ));
        }
    }

    #[test]
    fn group_keys_promql_still_errors_on_open_schema() {
        // An open schema can't prove a `by` key absent — an unresolved key there
        // is a resolution bug (the schema resolver seeds every referenced label),
        // not an absent label. Keep the strict error.
        let open = ts_value_schema(); // closed: false
        let job = || ColumnRef::Named("job".into());
        let open_scope = || Scope::unqualified(&open);
        assert!(matches!(
            resolve_group_keys_promql(&GroupKeys::by(vec![job()]), open_scope(), &[]),
            Err(ResolveError::NotFound { .. })
        ));
        // A `by` key a `without` below removed groups by the empty label.
        assert_eq!(
            resolve_group_keys_promql(&GroupKeys::by(vec![job()]), open_scope(), &["job"]),
            Ok(GroupKeys::by(vec![]))
        );
        // A `without` key may still be in the series identity, unless the
        // input `without` aggregate removed it: then it removes nothing.
        assert!(matches!(
            resolve_group_keys_promql(&GroupKeys::without(vec![job()]), open_scope(), &[]),
            Err(ResolveError::NotFound { .. })
        ));
        assert_eq!(
            resolve_group_keys_promql(&GroupKeys::without(vec![job()]), open_scope(), &["job"]),
            Ok(GroupKeys::without(vec![]))
        );
    }
}
