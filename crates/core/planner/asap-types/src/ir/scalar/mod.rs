//! Scalar expressions: value computation evaluated within the schema chosen by
//! the operator that owns them.
//!
//! A [`ScalarExpr`] never produces a table. It is owned by value by an operator
//! field (`Filter.pred`, `ProjectItem.expr`, `SortKey.expr`, `HAVING`, window
//! arguments, relabel values) or by a [`super::QueryRoot::Scalar`] query root.
//! The only operator references inside a scalar tree are the explicit
//! plan-reading variants (`PromqlScalarFromVector`, `ScalarSubquery`, `Exists`,
//! `InSubquery`); every traversal of the operator DAG follows them.

pub mod column_resolution;
pub mod expr_ir;
pub mod scalar_type_rules;

pub use column_resolution::{resolve_column_ref, ResolveError};
pub use expr_ir::{ArithmeticOpKind, ColumnRef, CompareOpKind, ScalarValue};

use std::rc::Rc;

use serde::{Deserialize, Serialize};

use crate::ir::operator::input::OperatorInput;
use crate::ir::operator::node::OperatorNode;
use crate::ir::scalar::scalar_type_rules::MapScalarFunction;
use crate::ir::schema::{ColumnId, DataType, Schema};
use crate::ir::SchemaDerivationError;

/// Which language's numeric and comparison rules an expression follows.
/// Both languages use `Float64`, so a result type alone does not preserve
/// NaN, ordering or error rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExprSemantics {
    Sql,
    Promql,
}

/// A scalar expression over the owning operator's input schema. Column
/// references are `Col`: positional [`ColumnId`]s once resolved, name-based
/// [`ColumnRef`]s in a front end's unresolved tree. `C` is how an
/// operator-reading variant refers to the operator it reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScalarExpr<C = Rc<OperatorNode>, Col = ColumnId> {
    Column(Col),
    Literal(ScalarValue),
    /// Unary minus.
    Negative {
        expr: Box<ScalarExpr<C, Col>>,
        semantics: ExprSemantics,
    },
    Compare {
        left: Box<ScalarExpr<C, Col>>,
        op: CompareOpKind,
        right: Box<ScalarExpr<C, Col>>,
        semantics: ExprSemantics,
    },
    /// Flat conjunction (logical AND). An empty list is vacuously true.
    BoolAnd(Vec<ScalarExpr<C, Col>>),
    /// Flat disjunction (logical OR). An empty list is vacuously false.
    BoolOr(Vec<ScalarExpr<C, Col>>),
    Not(Box<ScalarExpr<C, Col>>),
    IsNull(Box<ScalarExpr<C, Col>>),
    IsNotNull(Box<ScalarExpr<C, Col>>),
    /// `CAST(expr AS to)`; `try_cast` for SQL `TRY_CAST` (NULL on failure).
    Cast {
        expr: Box<ScalarExpr<C, Col>>,
        to: DataType,
        try_cast: bool,
    },
    /// `expr [NOT] IN (v1, v2, …)`.
    InList {
        expr: Box<ScalarExpr<C, Col>>,
        list: Vec<ScalarExpr<C, Col>>,
        negated: bool,
    },
    /// Scalar function call, e.g. `LOWER(col)`, `ABS(x)`.
    FunctionCall {
        name: String,
        args: Vec<ScalarExpr<C, Col>>,
    },
    Arithmetic {
        op: ArithmeticOpKind,
        left: Box<ScalarExpr<C, Col>>,
        right: Box<ScalarExpr<C, Col>>,
        semantics: ExprSemantics,
    },
    /// SQL `CASE` (both searched and simple forms). `operand` present for the
    /// simple form (`CASE expr WHEN …`), absent for searched.
    Case {
        operand: Option<Box<ScalarExpr<C, Col>>>,
        branches: Vec<(ScalarExpr<C, Col>, ScalarExpr<C, Col>)>,
        else_expr: Option<Box<ScalarExpr<C, Col>>>,
    },
    /// SQL `NOW()` / `CURRENT_TIMESTAMP`: the statement evaluation time.
    CurrentTimestamp,
    /// PromQL `time()`: the evaluation instant as Unix seconds (`Float64`).
    EvalTimestamp,
    /// Query parameter `$number` (numbered from 1), as in a prepared
    /// statement, of the type inferred from the expression it is compared
    /// with. A SIL free variable: the lowering with free variables replaces it by a
    /// join with its free variable's relation, so a planned query never holds one.
    QueryParameter {
        number: usize,
        data_type: DataType,
    },
    /// PromQL `scalar(v)`: the single sample of an instant vector, NaN
    /// otherwise. The referenced operator is a real plan dependency.
    PromqlScalarFromVector(C),
    /// An uncorrelated SQL scalar subquery: one column; zero rows is NULL,
    /// more than one row is an error.
    ScalarSubquery(C),
    /// SQL `[NOT] EXISTS (subquery)`.
    Exists {
        subquery: C,
        negated: bool,
    },
    /// SQL `expr [NOT] IN (subquery)` over a one-column relation.
    InSubquery {
        expr: Box<ScalarExpr<C, Col>>,
        subquery: C,
        negated: bool,
    },
}

/// A row-level filter predicate (WHERE clause / PromQL label matcher).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Predicate<C = Rc<OperatorNode>, Col = ColumnId>(pub ScalarExpr<C, Col>);

/// One item in a SELECT projection list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectItem<C = Rc<OperatorNode>, Col = ColumnId> {
    pub alias: Option<String>,
    pub expr: ScalarExpr<C, Col>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SortKey<C = Rc<OperatorNode>, Col = ColumnId> {
    pub expr: ScalarExpr<C, Col>,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl ScalarExpr {
    pub fn literal_f64(v: f64) -> Self {
        ScalarExpr::Literal(ScalarValue::Float64(v))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn column(id: ColumnId) -> Self {
        ScalarExpr::Column(id)
    }
}

impl<C, Col> ScalarExpr<C, Col> {
    /// The conjuncts of this expression: the items of a `BoolAnd`, those of
    /// nested `BoolAnd`s flattened (`a AND (b AND c)` gives `a`, `b`, `c`);
    /// otherwise `self` alone.
    pub fn conjuncts(&self) -> Vec<&Self> {
        match self {
            ScalarExpr::BoolAnd(items) => items.iter().flat_map(Self::conjuncts).collect(),
            _ => vec![self],
        }
    }

    /// The AND of `conjuncts`, or the one conjunct (at least one).
    pub fn conjunction(mut conjuncts: Vec<Self>) -> Self {
        match conjuncts.len() {
            1 => conjuncts.remove(0),
            _ => ScalarExpr::BoolAnd(conjuncts),
        }
    }

    /// The direct scalar sub-expressions.
    pub fn children(&self) -> Vec<&Self> {
        match self {
            ScalarExpr::Column(_)
            | ScalarExpr::Literal(_)
            | ScalarExpr::CurrentTimestamp
            | ScalarExpr::EvalTimestamp
            | ScalarExpr::QueryParameter { .. }
            | ScalarExpr::PromqlScalarFromVector(_)
            | ScalarExpr::ScalarSubquery(_)
            | ScalarExpr::Exists { .. } => vec![],
            ScalarExpr::Negative { expr, .. }
            | ScalarExpr::Not(expr)
            | ScalarExpr::IsNull(expr)
            | ScalarExpr::IsNotNull(expr)
            | ScalarExpr::Cast { expr, .. }
            | ScalarExpr::InSubquery { expr, .. } => vec![expr],
            ScalarExpr::Compare { left, right, .. }
            | ScalarExpr::Arithmetic { left, right, .. } => {
                vec![left, right]
            }
            ScalarExpr::BoolAnd(parts) | ScalarExpr::BoolOr(parts) => parts.iter().collect(),
            ScalarExpr::InList { expr, list, .. } => {
                let mut v = vec![expr.as_ref()];
                v.extend(list.iter());
                v
            }
            ScalarExpr::FunctionCall { args, .. } => args.iter().collect(),
            ScalarExpr::Case {
                operand,
                branches,
                else_expr,
            } => {
                let mut v = Vec::new();
                if let Some(op) = operand {
                    v.push(op.as_ref());
                }
                for (when, then) in branches {
                    v.push(when);
                    v.push(then);
                }
                if let Some(e) = else_expr {
                    v.push(e.as_ref());
                }
                v
            }
        }
    }

    /// The operator nodes this expression (transitively) reads: the explicit
    /// plan-reading variants. Every DAG traversal must follow these.
    pub fn operator_refs(&self) -> Vec<&C> {
        let mut out = Vec::new();
        self.collect_operator_refs(&mut out);
        out
    }

    fn collect_operator_refs<'a>(&'a self, out: &mut Vec<&'a C>) {
        out.extend(self.operator_ref());
        for child in self.children() {
            child.collect_operator_refs(out);
        }
    }

    /// The operator node this expression itself reads, not through its
    /// children: `scalar(v)`'s `v`, a scalar subquery, or the subquery of
    /// `EXISTS` / `IN`. `x + scalar(v)` reads none itself; its child
    /// `scalar(v)` reads `v`.
    pub fn operator_ref(&self) -> Option<&C> {
        match self {
            ScalarExpr::PromqlScalarFromVector(node)
            | ScalarExpr::ScalarSubquery(node)
            | ScalarExpr::Exists { subquery: node, .. }
            | ScalarExpr::InSubquery { subquery: node, .. } => Some(node),
            _ => None,
        }
    }

    /// Every column referenced anywhere in this expression (not inside
    /// referenced operator subgraphs, which have their own scope).
    pub fn columns_referenced(&self) -> Vec<Col>
    where
        Col: Clone,
    {
        let mut out = Vec::new();
        self.collect_columns(&mut out);
        out
    }

    fn collect_columns(&self, out: &mut Vec<Col>)
    where
        Col: Clone,
    {
        if let ScalarExpr::Column(column) = self {
            out.push(column.clone());
        }
        for child in self.children() {
            child.collect_columns(out);
        }
    }

    /// One walk over this expression that rebuilds it with every column
    /// reference mapped by `column` and every operator node it reads mapped
    /// by `f`, stopping at the first error. A sub-expression for which
    /// `replace` gives a result is replaced whole by it instead of walked.
    /// A front end binds name-based columns to positions with it.
    pub fn try_rewrite_parts<D, Col2, E>(
        &self,
        column: &mut impl FnMut(&Col) -> Result<Col2, E>,
        f: &mut impl FnMut(&C) -> Result<D, E>,
        replace: &mut impl FnMut(&Self) -> Option<Result<ScalarExpr<D, Col2>, E>>,
    ) -> Result<ScalarExpr<D, Col2>, E> {
        if let Some(replaced) = replace(self) {
            return replaced;
        }
        macro_rules! walk {
            ($e:expr) => {
                $e.try_rewrite_parts(column, f, replace)?
            };
        }
        macro_rules! walk_box {
            ($e:expr) => {
                Box::new(walk!($e))
            };
        }
        macro_rules! walk_all {
            ($es:expr) => {
                $es.iter()
                    .map(|e| e.try_rewrite_parts(column, f, replace))
                    .collect::<Result<Vec<_>, E>>()?
            };
        }
        Ok(match self {
            ScalarExpr::Column(c) => ScalarExpr::Column(column(c)?),
            ScalarExpr::Literal(v) => ScalarExpr::Literal(v.clone()),
            ScalarExpr::CurrentTimestamp => ScalarExpr::CurrentTimestamp,
            ScalarExpr::EvalTimestamp => ScalarExpr::EvalTimestamp,
            ScalarExpr::QueryParameter { number, data_type } => ScalarExpr::QueryParameter {
                number: *number,
                data_type: data_type.clone(),
            },
            ScalarExpr::PromqlScalarFromVector(node) => {
                ScalarExpr::PromqlScalarFromVector(f(node)?)
            }
            ScalarExpr::ScalarSubquery(node) => ScalarExpr::ScalarSubquery(f(node)?),
            ScalarExpr::Exists { subquery, negated } => ScalarExpr::Exists {
                subquery: f(subquery)?,
                negated: *negated,
            },
            ScalarExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                // The subquery first, as `operator_refs` lists it.
                let subquery = f(subquery)?;
                ScalarExpr::InSubquery {
                    expr: walk_box!(expr),
                    subquery,
                    negated: *negated,
                }
            }
            ScalarExpr::Negative { expr, semantics } => ScalarExpr::Negative {
                expr: walk_box!(expr),
                semantics: *semantics,
            },
            ScalarExpr::Compare {
                left,
                op,
                right,
                semantics,
            } => ScalarExpr::Compare {
                left: walk_box!(left),
                op: op.clone(),
                right: walk_box!(right),
                semantics: *semantics,
            },
            ScalarExpr::BoolAnd(parts) => ScalarExpr::BoolAnd(walk_all!(parts)),
            ScalarExpr::BoolOr(parts) => ScalarExpr::BoolOr(walk_all!(parts)),
            ScalarExpr::Not(e) => ScalarExpr::Not(walk_box!(e)),
            ScalarExpr::IsNull(e) => ScalarExpr::IsNull(walk_box!(e)),
            ScalarExpr::IsNotNull(e) => ScalarExpr::IsNotNull(walk_box!(e)),
            ScalarExpr::Cast { expr, to, try_cast } => ScalarExpr::Cast {
                expr: walk_box!(expr),
                to: to.clone(),
                try_cast: *try_cast,
            },
            ScalarExpr::InList {
                expr,
                list,
                negated,
            } => ScalarExpr::InList {
                expr: walk_box!(expr),
                list: walk_all!(list),
                negated: *negated,
            },
            ScalarExpr::FunctionCall { name, args } => ScalarExpr::FunctionCall {
                name: name.clone(),
                args: walk_all!(args),
            },
            ScalarExpr::Arithmetic {
                op,
                left,
                right,
                semantics,
            } => ScalarExpr::Arithmetic {
                op: op.clone(),
                left: walk_box!(left),
                right: walk_box!(right),
                semantics: *semantics,
            },
            ScalarExpr::Case {
                operand,
                branches,
                else_expr,
            } => ScalarExpr::Case {
                operand: match operand {
                    Some(e) => Some(walk_box!(e)),
                    None => None,
                },
                branches: branches
                    .iter()
                    .map(|(when, then)| {
                        Ok((
                            when.try_rewrite_parts(column, f, replace)?,
                            then.try_rewrite_parts(column, f, replace)?,
                        ))
                    })
                    .collect::<Result<Vec<_>, E>>()?,
                else_expr: match else_expr {
                    Some(e) => Some(walk_box!(e)),
                    None => None,
                },
            },
        })
    }
}

impl<C> ScalarExpr<C> {
    /// Rebuild this expression with `f` applied to every operator node it
    /// reads (recursively through scalar children). `f` may change the
    /// reference type, e.g. from `Rc<OperatorNode>` to a node id.
    pub fn map_operator_refs<D>(&self, f: &mut impl FnMut(&C) -> D) -> ScalarExpr<D> {
        self.map_parts(&mut |column| column, f)
    }

    /// This expression with every column reference renumbered by `column`;
    /// operator nodes it reads keep their own column scope.
    pub fn map_columns(&self, column: &mut impl FnMut(ColumnId) -> ColumnId) -> ScalarExpr<C>
    where
        C: Clone,
    {
        self.map_parts(column, &mut C::clone)
    }

    /// One walk over this expression: every column reference renumbered by
    /// `column`, every operator node it reads mapped by `f`.
    pub(crate) fn map_parts<D>(
        &self,
        column: &mut impl FnMut(ColumnId) -> ColumnId,
        f: &mut impl FnMut(&C) -> D,
    ) -> ScalarExpr<D> {
        self.rewrite_parts(column, f, &mut |_| None)
    }

    /// This expression with each sub-expression that reads an operator
    /// ([`Self::operator_ref`]) replaced by `replace(it)`. An executor
    /// binds the value such a read gives as an input column: `x >
    /// scalar(v)` becomes `x > Column(3)` when column 3 holds `scalar(v)`.
    pub fn replace_operator_refs(
        &self,
        replace: &mut impl FnMut(&ScalarExpr<C>) -> ScalarExpr<C>,
    ) -> ScalarExpr<C>
    where
        C: Clone,
    {
        self.rewrite_parts(&mut |column| column, &mut C::clone, &mut |expr| {
            expr.operator_ref().is_some().then(|| replace(expr))
        })
    }

    /// [`Self::try_rewrite_parts`] that cannot fail.
    fn rewrite_parts<D>(
        &self,
        column: &mut impl FnMut(ColumnId) -> ColumnId,
        f: &mut impl FnMut(&C) -> D,
        replace: &mut impl FnMut(&ScalarExpr<C>) -> Option<ScalarExpr<D>>,
    ) -> ScalarExpr<D> {
        let result: Result<_, std::convert::Infallible> = self.try_rewrite_parts(
            &mut |&id| Ok(column(id)),
            &mut |node| Ok(f(node)),
            &mut |expr| replace(expr).map(Ok),
        );
        match result {
            Ok(expr) => expr,
            Err(never) => match never {},
        }
    }
}

impl<C: OperatorInput> ScalarExpr<C> {
    /// Infer the `(DataType, nullable)` this expression produces against the
    /// input schema its owner evaluates it in. Unregistered functions are
    /// rejected. A reference to a field carrying summary state is an error:
    /// state must be evaluated before an expression can use it.
    pub fn scalar_type(&self, schema: &Schema) -> Result<(DataType, bool), SchemaDerivationError> {
        Ok(match self {
            ScalarExpr::CurrentTimestamp => (DataType::Timestamp, false),
            ScalarExpr::EvalTimestamp => (DataType::Float64, false),
            ScalarExpr::QueryParameter { data_type, .. } => (data_type.clone(), false),
            ScalarExpr::Column(id) => match schema.fields.get(*id) {
                Some(c) => match c.plain_dtype() {
                    Some(dtype) => (dtype.clone(), c.nullable),
                    None => {
                        return Err(SchemaDerivationError::InvalidScalarSignature(format!(
                            "column `{}` carries summary state and cannot be read as a value",
                            c.name
                        )))
                    }
                },
                None => return Err(signature("column outside scalar input scope")),
            },
            ScalarExpr::Literal(s) => match s {
                ScalarValue::Int64(_) => (DataType::Int64, false),
                ScalarValue::Float64(_) => (DataType::Float64, false),
                ScalarValue::Utf8(_) => (DataType::Utf8, false),
                ScalarValue::Boolean(_) => (DataType::Bool, false),
                ScalarValue::Null => (DataType::Null, true),
                ScalarValue::Interval { .. } => (DataType::Interval, false),
                ScalarValue::Timestamp(_) => (DataType::Timestamp, false),
            },
            ScalarExpr::Compare {
                left, right, op, ..
            } => {
                let (lt, ln) = left.scalar_type(schema)?;
                let (rt, rn) = right.scalar_type(schema)?;
                common_scalar_type(&lt, &rt)?;
                if matches!(
                    op,
                    CompareOpKind::Regex
                        | CompareOpKind::NotRegex
                        | CompareOpKind::Like
                        | CompareOpKind::NotLike
                        | CompareOpKind::ILike
                        | CompareOpKind::NotILike
                ) && (lt != DataType::Utf8 || rt != DataType::Utf8)
                {
                    return Err(signature("pattern comparison requires strings"));
                }
                (DataType::Bool, ln || rn)
            }
            ScalarExpr::BoolAnd(parts) | ScalarExpr::BoolOr(parts) => {
                let mut nullable = false;
                for part in parts {
                    let (ty, n) = part.scalar_type(schema)?;
                    require_bool(&ty)?;
                    nullable |= n;
                }
                (DataType::Bool, nullable)
            }
            ScalarExpr::Not(expr) => {
                let (ty, n) = expr.scalar_type(schema)?;
                require_bool(&ty)?;
                (DataType::Bool, n)
            }
            ScalarExpr::IsNull(expr) | ScalarExpr::IsNotNull(expr) => {
                expr.scalar_type(schema)?;
                (DataType::Bool, false)
            }
            ScalarExpr::InList { expr, list, .. } => {
                let (ty, mut nullable) = expr.scalar_type(schema)?;
                for item in list {
                    let (other, n) = item.scalar_type(schema)?;
                    common_scalar_type(&ty, &other)?;
                    nullable |= n;
                }
                (DataType::Bool, nullable)
            }
            ScalarExpr::Exists { subquery, .. } => {
                relation(subquery)?;
                (DataType::Bool, false)
            }
            ScalarExpr::InSubquery { expr, subquery, .. } => {
                let (ty, _) = expr.scalar_type(schema)?;
                let field = scalar_subquery_field(subquery)?;
                common_scalar_type(
                    &ty,
                    field
                        .plain_dtype()
                        .ok_or_else(|| signature("subquery returns state"))?,
                )?;
                (DataType::Bool, true)
            }
            ScalarExpr::Negative { expr, .. } => {
                let (dtype, nullable) = expr.scalar_type(schema)?;
                if !numeric(&dtype) && dtype != DataType::Interval {
                    return Err(signature("negation requires a number or interval"));
                }
                (dtype, nullable)
            }
            ScalarExpr::Arithmetic {
                op, left, right, ..
            } => {
                let (lt, ln) = left.scalar_type(schema)?;
                let (rt, rn) = right.scalar_type(schema)?;
                // Temporal subtraction yields a fixed duration with a unit, not a
                // calendar interval or a floating-point number. Until the IR can
                // preserve that unit, fail instead of publishing a numeric schema.
                if matches!(op, ArithmeticOpKind::Sub)
                    && matches!(lt, DataType::Date | DataType::Timestamp)
                    && matches!(rt, DataType::Date | DataType::Timestamp)
                {
                    return Err(SchemaDerivationError::InvalidScalarSignature(
                        "temporal subtraction produces an unsupported duration type".into(),
                    ));
                }
                let dtype = match (&lt, &rt) {
                    (DataType::Int64, DataType::Interval)
                    | (DataType::Interval, DataType::Int64)
                        if matches!(op, ArithmeticOpKind::Mul) =>
                    {
                        DataType::Interval
                    }
                    (DataType::Timestamp, DataType::Interval)
                        if matches!(op, ArithmeticOpKind::Add | ArithmeticOpKind::Sub) =>
                    {
                        DataType::Timestamp
                    }
                    (DataType::Interval, DataType::Timestamp)
                        if matches!(op, ArithmeticOpKind::Add) =>
                    {
                        DataType::Timestamp
                    }
                    (DataType::Date, DataType::Interval)
                        if matches!(op, ArithmeticOpKind::Add | ArithmeticOpKind::Sub) =>
                    {
                        DataType::Date
                    }
                    (DataType::Interval, DataType::Date) if matches!(op, ArithmeticOpKind::Add) => {
                        DataType::Date
                    }
                    (DataType::Interval, DataType::Interval)
                        if matches!(op, ArithmeticOpKind::Add | ArithmeticOpKind::Sub) =>
                    {
                        DataType::Interval
                    }
                    (DataType::Int64, DataType::Int64) => DataType::Int64,
                    _ if numeric(&lt) && numeric(&rt) => common_scalar_type(&lt, &rt)?,
                    _ => return Err(signature("invalid arithmetic operand types")),
                };
                (dtype, ln || rn)
            }
            ScalarExpr::Cast { to, try_cast, expr } => {
                let (_, nullable) = expr.scalar_type(schema)?;
                (to.clone(), *try_cast || nullable)
            }
            ScalarExpr::FunctionCall { name, args } => {
                if let Some(arity) =
                    crate::ir::scalar::scalar_type_rules::promql_function_arity(name)
                {
                    if args.len() != arity
                        || args
                            .iter()
                            .map(|a| a.scalar_type(schema))
                            .collect::<Result<Vec<_>, _>>()?
                            .iter()
                            .any(|t| *t != (DataType::Float64, false))
                    {
                        return Err(signature("PromQL function requires non-null float arguments of the declared arity"));
                    }
                    (DataType::Float64, false)
                } else if name == "promql_drop_metric_name" {
                    if args.len() != 1 || args[0].scalar_type(schema)? != (DataType::Utf8, false) {
                        return Err(SchemaDerivationError::InvalidScalarSignature(
                            "metric-name removal requires one non-null series identity".into(),
                        ));
                    }
                    (DataType::Utf8, false)
                } else if name == "asap_element_access" {
                    element_access_type(args, schema)
                        .map_err(SchemaDerivationError::InvalidScalarSignature)?
                } else if name == "asap_struct_field" {
                    struct_field_type(args, schema)
                        .map_err(SchemaDerivationError::InvalidScalarSignature)?
                } else if let Some(function) = MapScalarFunction::from_name(name) {
                    let arguments = args
                        .iter()
                        .map(|arg| arg.scalar_type(schema))
                        .collect::<Result<Vec<_>, _>>()?;
                    function
                        .output_type(&arguments)
                        .map_err(SchemaDerivationError::InvalidScalarSignature)?
                } else {
                    sql_function_type(name, args, schema)?
                }
            }
            ScalarExpr::Case {
                operand,
                branches,
                else_expr,
            } => {
                let operand = operand
                    .as_ref()
                    .map(|e| e.scalar_type(schema))
                    .transpose()?;
                let mut dtype = DataType::Null;
                let mut nullable = else_expr.is_none();
                for (condition, value) in branches {
                    let (condition, _) = condition.scalar_type(schema)?;
                    if let Some((ty, _)) = &operand {
                        common_scalar_type(ty, &condition)?;
                    } else {
                        require_bool(&condition)?;
                    }
                    let (ty, n) = value.scalar_type(schema)?;
                    dtype = common_scalar_type(&dtype, &ty)?;
                    nullable |= n;
                }
                if let Some(value) = else_expr {
                    let (ty, n) = value.scalar_type(schema)?;
                    dtype = common_scalar_type(&dtype, &ty)?;
                    nullable |= n;
                }
                (dtype, nullable)
            }
            // `scalar(v)` is one float sample (NaN when the vector is not
            // exactly one series); a scalar subquery is its single column.
            ScalarExpr::PromqlScalarFromVector(node) => {
                if node.result_kind() != super::OperatorResultKind::InstantVector {
                    return Err(signature("scalar() requires an instant vector"));
                }
                (DataType::Float64, false)
            }
            ScalarExpr::ScalarSubquery(node) => {
                let field = scalar_subquery_field(node)?;
                (
                    field
                        .plain_dtype()
                        .ok_or_else(|| signature("scalar subquery returns state"))?
                        .clone(),
                    true,
                )
            }
        })
    }
}

fn signature(message: &str) -> SchemaDerivationError {
    SchemaDerivationError::InvalidScalarSignature(message.into())
}
fn numeric(ty: &DataType) -> bool {
    matches!(ty, DataType::Int64 | DataType::Float64 | DataType::Null)
}
fn require_bool(ty: &DataType) -> Result<(), SchemaDerivationError> {
    if matches!(ty, DataType::Bool | DataType::Null) {
        Ok(())
    } else {
        Err(signature("boolean expression required"))
    }
}
fn common_scalar_type(a: &DataType, b: &DataType) -> Result<DataType, SchemaDerivationError> {
    if a == b || *b == DataType::Null {
        Ok(a.clone())
    } else if *a == DataType::Null {
        Ok(b.clone())
    } else if numeric(a) && numeric(b) {
        Ok(DataType::Float64)
    } else {
        Err(signature("incompatible scalar types"))
    }
}
fn relation<C: OperatorInput>(node: &C) -> Result<(), SchemaDerivationError> {
    if node.result_kind() == super::OperatorResultKind::Relation {
        Ok(())
    } else {
        Err(signature("SQL subquery requires a relation"))
    }
}
fn scalar_subquery_field<C: OperatorInput>(
    node: &C,
) -> Result<&crate::ir::schema::Field, SchemaDerivationError> {
    relation(node)?;
    match node.schema().fields.as_slice() {
        [field] => Ok(field),
        _ => Err(signature("scalar subquery requires exactly one column")),
    }
}
fn sql_function_type<C: OperatorInput>(
    name: &str,
    args: &[ScalarExpr<C>],
    schema: &Schema,
) -> Result<(DataType, bool), SchemaDerivationError> {
    let types = args
        .iter()
        .map(|a| a.scalar_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    let nullable = types.iter().any(|(_, n)| *n);
    let name = name.to_ascii_lowercase();
    match (name.as_str(), types.as_slice()) {
        ("abs" | "ceil" | "floor" | "round", [(ty, _)]) if numeric(ty) => {
            Ok((ty.clone(), nullable))
        }
        ("sqrt" | "exp" | "ln" | "log2" | "log10" | "sin" | "cos" | "tan", [(ty, _)])
            if numeric(ty) =>
        {
            Ok((DataType::Float64, nullable))
        }
        ("lower" | "upper" | "trim" | "btrim" | "ltrim" | "rtrim", [(DataType::Utf8, _)]) => {
            Ok((DataType::Utf8, nullable))
        }
        ("length" | "char_length" | "character_length" | "octet_length", [(DataType::Utf8, _)]) => {
            Ok((DataType::Int64, nullable))
        }
        ("label_replace", [(DataType::Utf8, _), (DataType::Utf8, _), (DataType::Utf8, _)]) => {
            Ok((DataType::Utf8, false))
        }
        ("label_join" | "concat", [_, ..]) if types.iter().all(|(t, _)| *t == DataType::Utf8) => {
            Ok((DataType::Utf8, nullable))
        }
        ("date_trunc", [(DataType::Utf8, _), (DataType::Timestamp, _)]) => {
            Ok((DataType::Timestamp, nullable))
        }
        // `EXTRACT(part FROM t)` plans as `date_part`. DataFusion requires a
        // constant part and returns Float64 for `epoch`, an integer otherwise.
        // Like DataFusion, strip one pair of quotes first: the generic dialect
        // plans `EXTRACT('epoch' FROM t)` with the part `'epoch'`.
        ("date_part", [(DataType::Utf8, _), (DataType::Timestamp | DataType::Date, _)]) => {
            match &args[0] {
                ScalarExpr::Literal(ScalarValue::Utf8(part)) => Ok((
                    if part
                        .strip_prefix(['\'', '"'])
                        .and_then(|p| p.strip_suffix(['\'', '"']))
                        .unwrap_or(part)
                        .eq_ignore_ascii_case("epoch")
                    {
                        DataType::Float64
                    } else {
                        DataType::Int64
                    },
                    nullable,
                )),
                _ => Err(signature("date_part requires a constant part")),
            }
        }
        ("regexp_like", [(DataType::Utf8, _), (DataType::Utf8, _)]) => {
            Ok((DataType::Bool, nullable))
        }
        ("regexp_replace", [(DataType::Utf8, _), (DataType::Utf8, _), (DataType::Utf8, _)]) => {
            Ok((DataType::Utf8, nullable))
        }
        ("nullif", [(a, _), (b, _)]) => {
            common_scalar_type(a, b)?;
            Ok((a.clone(), true))
        }
        ("coalesce", [_, ..]) => {
            let mut ty = DataType::Null;
            for (arg, _) in &types {
                ty = common_scalar_type(&ty, arg)?;
            }
            Ok((ty, types.iter().all(|(_, n)| *n)))
        }
        _ => Err(signature(&format!(
            "unregistered scalar function or invalid signature: {name}"
        ))),
    }
}

/// Resolve the bounded canonical `asap_struct_field(struct, selector)` operation.
/// Selectors are positive 1-based literal ordinals or exact literal field names.
pub fn struct_field_type<C: OperatorInput>(
    args: &[ScalarExpr<C>],
    schema: &Schema,
) -> Result<(DataType, bool), String> {
    let [input, selector] = args else {
        return Err("struct field access requires a struct and constant selector".into());
    };
    let (dtype, nullable) = input
        .scalar_type(schema)
        .map_err(|error| error.to_string())?;
    if nullable {
        return Err("nullable struct container access is unsupported".into());
    }
    let DataType::Struct { fields } = dtype else {
        return Err("struct field access requires a Struct input".into());
    };
    let field = match selector {
        ScalarExpr::Literal(ScalarValue::Int64(index)) if *index > 0 => usize::try_from(*index - 1)
            .ok()
            .and_then(|index| fields.get(index))
            .ok_or("struct field ordinal is out of bounds")?,
        ScalarExpr::Literal(ScalarValue::Utf8(name)) => {
            let mut matches = fields.iter().filter(|field| field.name == *name);
            let field = matches.next().ok_or("struct field name does not exist")?;
            if matches.next().is_some() {
                return Err("struct field name is ambiguous".into());
            }
            field
        }
        _ => {
            return Err(
                "struct field selector must be a positive ordinal or field-name literal".into(),
            )
        }
    };
    Ok((field.dtype.clone(), field.nullable))
}

/// Resolve `asap_element_access(collection, index)`: Map access through the
/// map function contract, List access with integer indices.
pub fn element_access_type<C: OperatorInput>(
    args: &[ScalarExpr<C>],
    schema: &Schema,
) -> Result<(DataType, bool), String> {
    let [input, index] = args else {
        return Err("element access requires a collection and index".into());
    };
    let source = input.scalar_type(schema).map_err(|e| e.to_string())?;
    let key = index.scalar_type(schema).map_err(|e| e.to_string())?;
    match &source.0 {
        DataType::Map { .. } => MapScalarFunction::Access.output_type(&[source, key]),
        DataType::List { element } => {
            if source.1 {
                return Err("nullable List container access is unsupported".into());
            }
            if !matches!(key.0, DataType::Int64 | DataType::Null) {
                return Err("List index must have integer type".into());
            }
            if matches!(index, ScalarExpr::Literal(ScalarValue::Int64(0))) {
                return Err(
                    "literal zero List index is unsupported without constant-array proof".into(),
                );
            }
            Ok((
                element.dtype.clone(),
                element.nullable || key.1 || key.0 == DataType::Null,
            ))
        }
        _ => Err("element access requires a Map or List".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::operator::arguments::Source;
    use crate::ir::schema::{Field, FieldDataType};
    use crate::ir::{NonASAPOp, OperatorNode};

    fn call(name: &str, args: Vec<ScalarExpr>) -> ScalarExpr {
        ScalarExpr::FunctionCall {
            name: name.into(),
            args,
        }
    }

    /// `a AND (b AND c)` has the conjuncts `a`, `b` and `c`; an expression
    /// that is not an `AND` is its own one conjunct.
    #[test]
    fn nested_ands_flatten_into_one_list_of_conjuncts() {
        let (a, b, c) = (int(1), int(2), int(3));
        let nested = ScalarExpr::BoolAnd(vec![
            a.clone(),
            ScalarExpr::BoolAnd(vec![b.clone(), c.clone()]),
        ]);
        assert_eq!(nested.conjuncts(), vec![&a, &b, &c]);
        assert_eq!(a.conjuncts(), vec![&a]);
    }

    fn int(v: i64) -> ScalarExpr {
        ScalarExpr::Literal(ScalarValue::Int64(v))
    }

    fn utf8(v: &str) -> ScalarExpr {
        ScalarExpr::Literal(ScalarValue::Utf8(v.into()))
    }

    /// Shifting an instant by a duration stays an instant and shifting a date
    /// stays a date (`l_shipdate + INTERVAL '30' DAY`), never numeric.
    #[test]
    fn interval_arithmetic_keeps_the_temporal_type() {
        let schema = Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("d", DataType::Date, false),
        ]);
        let thirty_days = || {
            Box::new(ScalarExpr::Literal(ScalarValue::Interval {
                months: 0,
                days: 30,
                nanos: 0,
            }))
        };
        let shift = |left: Box<ScalarExpr>, op| ScalarExpr::Arithmetic {
            op,
            left,
            right: thirty_days(),
            semantics: ExprSemantics::Sql,
        };
        let ty = |e: ScalarExpr| e.scalar_type(&schema).unwrap().0;
        assert_eq!(
            ty(shift(
                Box::new(ScalarExpr::Column(0)),
                ArithmeticOpKind::Add
            )),
            DataType::Timestamp
        );
        assert_eq!(
            ty(shift(
                Box::new(ScalarExpr::Column(1)),
                ArithmeticOpKind::Sub
            )),
            DataType::Date
        );
        assert_eq!(
            ty(shift(thirty_days(), ArithmeticOpKind::Add)),
            DataType::Interval
        );
    }

    /// `date_part` (what SQL `EXTRACT` plans to) and `regexp_replace` type as
    /// DataFusion types them: an integer, or Float64 for the `epoch` part, and
    /// a string. A non-constant part and a non-string input stay rejected.
    #[test]
    fn date_part_and_regexp_replace_type_like_datafusion() {
        let schema = Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("d", DataType::Date, true),
            Field::plain("url", DataType::Utf8, false),
        ]);
        let ty = |e: ScalarExpr| e.scalar_type(&schema);
        let col = ScalarExpr::Column;
        assert_eq!(
            ty(call("date_part", vec![utf8("MINUTE"), col(0)])).unwrap(),
            (DataType::Int64, false)
        );
        assert_eq!(
            ty(call("date_part", vec![utf8("epoch"), col(0)])).unwrap(),
            (DataType::Float64, false)
        );
        assert_eq!(
            ty(call("date_part", vec![utf8("'epoch'"), col(0)])).unwrap(),
            (DataType::Float64, false)
        );
        assert_eq!(
            ty(call("date_part", vec![utf8("year"), col(1)])).unwrap(),
            (DataType::Int64, true)
        );
        assert!(ty(call("date_part", vec![col(2), col(0)])).is_err());
        assert_eq!(
            ty(call(
                "regexp_replace",
                vec![col(2), utf8("^https?://([^/]+)/.*$"), utf8("\\1")]
            ))
            .unwrap(),
            (DataType::Utf8, false)
        );
        assert!(ty(call("regexp_replace", vec![col(0), utf8("a"), utf8("b")])).is_err());
    }

    #[test]
    fn canonical_projection_uses_map_signature_and_rejects_invalid_arity() {
        let project = |expr: ScalarExpr| NonASAPOp::Project {
            cols: vec![ProjectItem {
                alias: Some("result".into()),
                expr,
            }],
            child: OperatorNode::new_shared(crate::ir::Operator::NonASAP(NonASAPOp::Scan {
                source: Source::Table {
                    table_ref: "t".into(),
                },
                predicates: vec![],
                schema: Schema::new(vec![
                    Field::plain("k", DataType::Utf8, false),
                    Field::plain("v", DataType::Int64, true),
                ]),
            }))
            .unwrap(),
        };
        let map = call("map", vec![ScalarExpr::Column(0), ScalarExpr::Column(1)]);
        let schema = project(map.clone()).output_schema().unwrap();
        assert_eq!(
            schema.fields[0].dtype,
            DataType::Map {
                key: Box::new(DataType::Utf8),
                value: Box::new(DataType::Int64),
                value_nullable: true
            }
        );
        assert!(!schema.fields[0].nullable);
        let lookup = call("asap_map_access", vec![map, utf8("missing")]);
        assert_eq!(
            project(lookup).output_schema().unwrap().fields[0],
            Field::plain("result", DataType::Int64, true)
        );
        assert!(project(call("map", vec![ScalarExpr::Column(0)]))
            .output_schema()
            .is_err());
    }

    fn record_schema() -> Schema {
        Schema::new(vec![Field::plain(
            "record",
            DataType::Struct {
                fields: vec![
                    Field::new("ts", DataType::Int64, false),
                    Field::new(
                        "values",
                        DataType::List {
                            element: Box::new(Field::new("item", DataType::Float64, true)),
                        },
                        true,
                    ),
                ],
            },
            false,
        )])
    }

    fn field_access(selector: ScalarExpr) -> ScalarExpr {
        call("asap_struct_field", vec![ScalarExpr::Column(0), selector])
    }

    #[test]
    fn field_access_reuses_nested_field_type_and_nullability() {
        let schema = record_schema();
        assert_eq!(
            field_access(int(1)).scalar_type(&schema).unwrap(),
            (DataType::Int64, false)
        );
        let named = field_access(utf8("values"));
        let ordinal = field_access(int(2));
        assert_eq!(
            named.scalar_type(&schema).unwrap(),
            ordinal.scalar_type(&schema).unwrap()
        );
        assert_eq!(
            named.scalar_type(&schema).unwrap(),
            (
                DataType::List {
                    element: Box::new(Field::new("item", DataType::Float64, true))
                },
                true
            )
        );
        let roundtrip: ScalarExpr =
            serde_json::from_str(&serde_json::to_string(&named).unwrap()).unwrap();
        assert_eq!(roundtrip, named);
    }

    #[test]
    fn unsupported_field_access_is_an_error_not_placeholder_typing() {
        for selector in [
            ScalarExpr::Column(0),
            int(0),
            int(-1),
            int(3),
            utf8("missing"),
        ] {
            assert!(field_access(selector)
                .scalar_type(&record_schema())
                .is_err());
        }
        let mut ambiguous = record_schema();
        if let FieldDataType::Plain(DataType::Struct { fields }) = &mut ambiguous.fields[0].dtype {
            fields.push(Field::new("ts", DataType::Utf8, false));
        }
        assert!(field_access(utf8("ts")).scalar_type(&ambiguous).is_err());
        let mut nullable = record_schema();
        nullable.fields[0].nullable = true;
        assert!(field_access(int(1)).scalar_type(&nullable).is_err());
    }

    fn element_access(index: ScalarExpr) -> ScalarExpr {
        call("asap_element_access", vec![ScalarExpr::Column(0), index])
    }

    #[test]
    fn list_index_preserves_nested_element_metadata() {
        let element = DataType::Struct {
            fields: vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("value", DataType::Float64, true),
            ],
        };
        let schema = Schema::new(vec![
            Field::plain(
                "samples",
                DataType::List {
                    element: Box::new(Field::new("item", element.clone(), false)),
                },
                false,
            ),
            Field::plain("i", DataType::Int64, true),
        ]);
        for index in [1, -1, 100] {
            assert_eq!(
                element_access(int(index)).scalar_type(&schema).unwrap(),
                (element.clone(), false)
            );
        }
        assert_eq!(
            element_access(ScalarExpr::Column(1))
                .scalar_type(&schema)
                .unwrap(),
            (element.clone(), true)
        );
        assert!(element_access(int(0)).scalar_type(&schema).is_err());
        assert!(element_access(ScalarExpr::literal_f64(1.0))
            .scalar_type(&schema)
            .is_err());
        let nested = call("asap_struct_field", vec![element_access(int(1)), int(2)]);
        assert_eq!(
            nested.scalar_type(&schema).unwrap(),
            (DataType::Float64, true)
        );
        let roundtrip: ScalarExpr =
            serde_json::from_value(serde_json::to_value(&nested).unwrap()).unwrap();
        assert_eq!(roundtrip, nested);
    }

    #[test]
    fn generic_map_lookup_reuses_legacy_signature() {
        let schema = Schema::new(vec![Field::plain(
            "m",
            DataType::Map {
                key: Box::new(DataType::Utf8),
                value: Box::new(DataType::Int64),
                value_nullable: false,
            },
            false,
        )]);
        let legacy = call("asap_map_access", vec![ScalarExpr::Column(0), utf8("k")]);
        assert_eq!(
            element_access(utf8("k")).scalar_type(&schema).unwrap(),
            legacy.scalar_type(&schema).unwrap()
        );
    }
}
