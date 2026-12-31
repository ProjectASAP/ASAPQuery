//! SQL → the name-based front-end tree
//! ([`UnresolvedOp`](asap_frontend_common::UnresolvedOp) /
//! [`UnresolvedScalar`](asap_frontend_common::UnresolvedScalar)).
//!
//! Parses SQL via DataFusion (over the catalog's registered tables), then
//! walks the unoptimized `LogicalPlan` and emits `UnresolvedOp` nodes with
//! unresolved `ColumnRef`s directly (issue ProjectASAP/ASAPPlanner#179) — the same tree shape
//! [`resolve_root`](asap_frontend_common::resolve_root) binds into the
//! positional, unified `OperatorNode` IR. Unlike PromQL's front end, SQL's
//! Ordinary SQL `Aggregate` nodes are `Reduction::Reduce`. The explicit
//! `asap_rate`/`asap_increase` bridge is the narrow exception: it
//! spells a time-series range reducer with an explicit value, time-index, and
//! window and therefore lowers to the same `TimeRange` + `PerEntity` shape as
//! its PromQL counterpart. The front end also has to fold a `WHERE` directly
//! over a bare table scan onto
//! `Scan.predicates` itself (`filter_or_fold`) — canonical's invariant that a
//! `Filter` never sits directly over a `Scan` — since front ends producing
//! this shape are responsible for it now, not a converter.
//!
//! Heavy-hitter `topk` recognition (`ORDER BY count(...) DESC LIMIT k`) is
//! *not* done here: SQL emits a plain `Sort`/`Limit`, and the shared
//! `canonicalize` pass (issue ProjectASAP/ASAPPlanner#34, run by `resolve_root`) recognises the
//! count-ranked shape positionally, so a SQL `ORDER BY`/`LIMIT` and a PromQL
//! `topk(...)` converge without either front end special-casing the other's
//! syntax.

use asap_types::ir::Slot;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::compute::kernels::cast_utils::parse_interval_month_day_nano;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, FieldRef};
use datafusion::catalog::MemorySchemaProvider;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column as DfColumn, DFSchema, ScalarValue as DfScalarValue};
use datafusion::datasource::MemTable;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    self, lit, AggregateUDF, Case, ColumnarValue, Distinct, Expr, ExprSchemable, JoinType,
    LogicalPlan, PartitionEvaluator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    SimpleAggregateUDF, TypeSignature, Volatility, WindowFrameBound as DfWindowFrameBound,
    WindowFrameUnits as DfWindowFrameUnits, WindowFunctionDefinition, WindowUDF, WindowUDFImpl,
};
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::optimizer::{AnalyzerRule, OptimizerConfig};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::DFParser;
use datafusion::sql::sqlparser::dialect::GenericDialect;

use asap_frontend_common::{
    resolve_root, UnresolvedOp as Unresolved, UnresolvedProjectItem as ProjectItem,
    UnresolvedScalar as Scalar, UnresolvedSortKey as SortKey,
};
use asap_sql_function_catalog::{AggSemantic, Arity, RewriteKind};
use asap_types::ir::operator::agg_intent::AggIntent;
use asap_types::ir::operator::arguments::{
    AtModifier, GroupKeys, Reduction, Source, TimeShift, WindowFrame, WindowFrameBound,
    WindowFrameOffset, WindowFrameUnits,
};
use asap_types::ir::schema::{DataType, FieldDataType, Schema};
use asap_types::ir::TimeRangeKind;

use asap_types::ir::operator::{JoinKind, RelationalSetOpKind, WindowFuncKind};
use asap_types::ir::scalar::{
    resolve_column_ref, ColumnRef, CompareOpKind, Predicate, ScalarValue,
};
use asap_types::workload::SqlDialect;

use crate::error::SqlError as LoweringError;

mod clickhouse_ast;
mod collection_udfs;
mod expr;
mod types;

pub use types::SqlCatalog;

use self::types::{arrow_to_dtype, scalar_value_to_asap, schema_to_arrow};

/// Lowers SQL strings to the name-based [`UnresolvedOp`](asap_frontend_common::UnresolvedOp)
/// tree over a table [`SqlCatalog`]. Call
/// [`resolve_root`](asap_frontend_common::resolve_root) on the result for
/// the resolved operator DAG.
pub(crate) struct SqlLowerer<'a> {
    catalog: &'a SqlCatalog,
    dialect: SqlDialect,
    /// Whether a trailing window keeps each bound's openness exactly
    /// (`QueryRequirements::exact_bounds`); otherwise it is read as
    /// `(T - w, T]` ([`trailing_window_of_scan`]).
    exact_bounds: bool,
    /// Set by the lowering when a trailing window was read as `(T - w, T]`
    /// although SQL's bounds select other rows on a boundary (a closed
    /// start, an open end).
    boundary_rows_approximated: Cell<bool>,
}

impl<'a> SqlLowerer<'a> {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn new(catalog: &'a SqlCatalog) -> Self {
        Self::with_dialect(catalog, SqlDialect::DataFusionSQL)
    }

    /// Parse under a specific SQL dialect (e.g. `ClickhouseSQL`, which maps to
    /// sqlparser's vendored `ClickHouseDialect` — array-lambda syntax and
    /// `arr[-1]` indexing parse under it that don't parse generically). This
    /// only changes *parsing*: a ClickHouse-only builtin function not listed
    /// in `asap_sql_function_catalog::CLICKHOUSE_BUILTINS` (`uniqExact` and
    /// `countIf` are; most of ClickHouse's builtin surface isn't yet) is
    /// still unknown to DataFusion's planner and still fails there, and
    /// `ElasticSQL` has no vendored parser at all.
    pub(crate) fn with_dialect(catalog: &'a SqlCatalog, dialect: SqlDialect) -> Self {
        Self {
            catalog,
            dialect,
            exact_bounds: false,
            boundary_rows_approximated: Cell::new(false),
        }
    }

    /// The lowerer keeping each trailing-window bound's openness exactly
    /// when `exact_bounds` holds ([`trailing_window_of_scan`]).
    pub(crate) fn with_exact_bounds(mut self, exact_bounds: bool) -> Self {
        self.exact_bounds = exact_bounds;
        self
    }

    /// Whether a lowering so far read a trailing window as `(T - w, T]`
    /// where SQL's bounds select other rows on a boundary: the rows exactly
    /// on it are then not covered by the query's accuracy target.
    pub(crate) fn boundary_rows_approximated(&self) -> bool {
        self.boundary_rows_approximated.get()
    }

    /// Parse + lower a SQL query to the name-based tree.
    ///
    /// Runs `ApplyFunctionRewrites` — the single `AnalyzerRule` DataFusion's
    /// own `Analyzer` uses internally to apply `FunctionRewrite`s, called
    /// directly rather than through `Analyzer::execute_and_check` — over the
    /// raw parsed plan before lowering, carrying only
    /// `ClickHouseBuiltinRewrite` (catalog-driven, see its own doc — it
    /// covers every `asap_sql_function_catalog::CLICKHOUSE_BUILTINS` entry,
    /// not just one). `ctx.sql(...).into_unoptimized_plan()` alone returns
    /// `SqlToRel`'s output untouched, and a `FunctionRewrite` only ever runs
    /// as part of this rule, so calling it directly is unavoidable to make
    /// the rewrite fire. Its `analyze()` already does a full
    /// `transform_up_with_subqueries` over the whole plan, so it needs no
    /// wrapping `Analyzer` at all — deliberately not
    /// `Analyzer::execute_and_check` (whether with the default 5-rule
    /// analyzer or an empty one carrying just this rewrite): that method
    /// runs an unconditional post-check (`check_plan`, hardcoded, not itself
    /// a rule) that isn't wanted here — e.g. it independently rejects a
    /// multi-column `IN (subquery)` before `lower_in_subquery`'s own arity
    /// check would. Going straight to `ApplyFunctionRewrites` avoids that
    /// entirely. TypeCoercion then records implicit conversions explicitly,
    /// including timestamp literals in predicates, before IR validation.
    pub(crate) async fn lower(&self, sql: &str) -> Result<Unresolved, LoweringError> {
        let ctx = self.build_context()?;
        let state = ctx.state();
        let statement = if matches!(self.dialect, SqlDialect::ClickhouseSQL) {
            let mut statement =
                state.sql_to_statement(sql, &datafusion::config::Dialect::ClickHouse)?;
            if let datafusion::sql::parser::Statement::Statement(ast) = &mut statement {
                clickhouse_ast::normalize(ast)?;
            }
            statement
        } else {
            let mut statements = DFParser::parse_sql_with_dialect(sql, &GenericDialect)?;
            let (Some(statement), true) = (statements.pop_front(), statements.is_empty()) else {
                return Err(LoweringError::UnsupportedFeature(
                    "exactly one SQL statement per query".into(),
                ));
            };
            statement
        };
        let plan = state.statement_to_plan(statement).await?;
        let rewriter = ApplyFunctionRewrites::new(vec![Arc::new(ClickHouseBuiltinRewrite)]);
        let plan = rewriter.analyze(plan, &ctx.state().options())?;
        // DataFusion types a query parameter (`$1`) from the expression it is
        // compared with, but not in HAVING: type the rest over each node's
        // inputs (`count(*) > $1` as Int64). A plan without one is unchanged.
        let mut holds_a_placeholder = false;
        plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                expr.apply(|nested| {
                    holds_a_placeholder |= matches!(nested, Expr::Placeholder(_));
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        let plan = match holds_a_placeholder {
            false => plan,
            true => {
                plan.transform_up_with_subqueries(|node| {
                    let mut schema = DFSchema::empty();
                    for input in node.inputs() {
                        schema.merge(input.schema());
                    }
                    node.map_expressions(|expr| {
                        let (expr, _) = expr.infer_placeholder_types(&schema)?;
                        Ok(Transformed::yes(expr))
                    })
                })?
                .data
            }
        };
        // Output schemas omit predicate and nested-expression types. Check the
        // typed SQL plan before lowering erases fixed-duration units.
        plan.apply_with_subqueries(|node| {
            let mut schema = DFSchema::empty();
            for input in node.inputs() {
                schema.merge(input.schema());
            }
            schema.merge(node.schema());
            node.apply_expressions(|expr| {
                expr.apply(|nested| {
                    if let Expr::BinaryExpr(binary) = nested {
                        if binary.op == logical_expr::Operator::Minus
                            // DataFusion types `date - date` as an Int64 day
                            // count, which the canonical DAG has no shape for.
                            && (matches!(
                                (binary.left.get_type(&schema)?, binary.right.get_type(&schema)?),
                                (ArrowDataType::Date32, ArrowDataType::Date32)
                                    | (ArrowDataType::Date64, ArrowDataType::Date64)
                            ) || matches!(
                                nested.get_type(&schema)?,
                                ArrowDataType::Duration(_)
                            ))
                        {
                            return Err(datafusion::common::DataFusionError::Plan(
                                "temporal subtraction produces an unsupported duration type".into(),
                            ));
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        let plan = datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new()
            .analyze(plan, &ctx.state().options())?;
        let plan = drop_integer_decimal_widening(plan)?;
        self.lower_plan(&plan)
    }

    /// Register the catalog tables (empty Arrow `MemTable`s) so DataFusion can
    /// resolve table/column references during planning.
    fn build_context(&self) -> Result<SessionContext, LoweringError> {
        let dialect_name = match &self.dialect {
            SqlDialect::DataFusionSQL => "generic",
            SqlDialect::ClickhouseSQL => "ClickHouse",
            SqlDialect::ElasticSQL => {
                return Err(LoweringError::UnsupportedDialect("ElasticSQL".into()))
            }
        };
        // ClickHouse identifiers are case-sensitive, so `UserID` must not be
        // folded to `userid`. Function names are lowercased regardless.
        let config = SessionConfig::new()
            .set_str("datafusion.sql_parser.dialect", dialect_name)
            .set_bool(
                "datafusion.sql_parser.enable_ident_normalization",
                !matches!(self.dialect, SqlDialect::ClickhouseSQL),
            );
        let ctx = SessionContext::new_with_config(config);
        if matches!(self.dialect, SqlDialect::ClickhouseSQL) {
            collection_udfs::register(&ctx);
        }
        // A catalog key like "bgp.bgp_updates" schema-qualifies the table
        // (e.g. a ClickHouse database name). DataFusion requires the parent
        // schema to be registered before a qualified table can be, so create
        // it on demand.
        let catalog_provider = ctx.catalog("datafusion").ok_or_else(|| {
            LoweringError::InvalidExpression("default \"datafusion\" catalog missing".into())
        })?;
        for (name, schema) in &self.catalog.tables {
            if let Some((schema_name, _)) = name.split_once('.') {
                if catalog_provider.schema(schema_name).is_none() {
                    catalog_provider
                        .register_schema(schema_name, Arc::new(MemorySchemaProvider::new()))?;
                }
            }
            let arrow_schema = Arc::new(schema_to_arrow(schema));
            let mem_table = MemTable::try_new(arrow_schema, vec![vec![]])?;
            ctx.register_table(name.as_str(), Arc::new(mem_table))?;
        }
        // Register a stub `AggregateUDF` for every catalog-listed
        // ClickHouse-only builtin, purely so DataFusion's planner can
        // resolve its name during parsing — `lower()` rewrites every call
        // site to a native DataFusion aggregate via `ClickHouseBuiltinRewrite`
        // before `lower_plan` sees it.
        for builtin in asap_sql_function_catalog::CLICKHOUSE_BUILTINS {
            ctx.register_udaf(clickhouse_builtin_stub_udaf(builtin.name, builtin.arity));
        }
        // Register a stub `ScalarUDF` for every catalog-listed ClickHouse-only
        // *scalar* builtin — same reason as the `AggregateUDF` loop above
        // (DataFusion otherwise rejects the call as an unknown function
        // during `SqlToRel` conversion), but with no rewrite step to follow:
        // `lower_expr`'s `Expr::ScalarFunction` arm already lowers any
        // scalar call generically to `UnresolvedScalar::FunctionCall { name,
        // args }`, so registering the stub is the entire fix (issue ProjectASAP/ASAPPlanner#230).
        for builtin in asap_sql_function_catalog::CLICKHOUSE_SCALAR_BUILTINS {
            ctx.register_udf(clickhouse_scalar_builtin_stub_udf(
                builtin.name,
                builtin.arity,
            ));
        }
        // Planning-only relation markers.  They let a workload author state
        // the PromQL temporal/classic-histogram semantics of an equivalent SQL
        // rewrite without teaching the canonical IR a second, SQL-specific
        // spelling of either operation.  `lower_projection` consumes these
        // calls; they can never survive as executable scalar functions.
        for (name, arity) in [
            ("asap_promql_subquery", Arity::Exact(2)),
            ("asap_histogram_quantile", Arity::Exact(1)),
        ] {
            ctx.register_udf(clickhouse_scalar_builtin_stub_udf(name, arity));
        }
        // Register a stub `WindowUDF` for every catalog-listed ClickHouse-only
        // *window* builtin — same reason as the two loops above, but with no
        // rewrite step to follow: `lower_window_func_kind` already maps each
        // name directly to its own `WindowFuncKind` variant (issue ProjectASAP/ASAPPlanner#267).
        for builtin in asap_sql_function_catalog::CLICKHOUSE_WINDOW_BUILTINS {
            ctx.register_udwf(clickhouse_window_builtin_stub_udwf(
                builtin.name,
                builtin.arity,
            ));
        }
        Ok(ctx)
    }

    pub(super) fn lower_plan(&self, plan: &LogicalPlan) -> Result<Unresolved, LoweringError> {
        match plan {
            LogicalPlan::TableScan(scan) => self.lower_table_scan(scan),
            // The one empty input row of a `SELECT` without `FROM`.
            LogicalPlan::EmptyRelation(empty) => Ok(Unresolved::Values {
                rows: if empty.produce_one_row {
                    vec![vec![]]
                } else {
                    vec![]
                },
                schema: Schema {
                    fields: vec![],
                    time_index: None,
                    unique_keys: vec![],
                    closed: true,
                },
            }),
            LogicalPlan::Values(values) => self.lower_values(values),
            LogicalPlan::Filter(filter) => self.lower_filter(filter),
            LogicalPlan::Projection(proj) => self.lower_projection(proj),
            LogicalPlan::Aggregate(agg) => self.lower_aggregate(agg),
            LogicalPlan::Sort(sort) => self.lower_sort(sort),
            LogicalPlan::Limit(limit) => self.lower_limit(limit),
            LogicalPlan::Distinct(d) => match d {
                Distinct::On(_) => Err(LoweringError::UnsupportedFeature("DISTINCT ON".into())),
                Distinct::All(input) => Ok(Unresolved::Dedup {
                    cols: vec![],
                    child: Rc::new(self.lower_plan(input)?),
                }),
            },
            LogicalPlan::Union(u) => {
                // Fold n inputs left-associatively into SetOp { Union, all: true }.
                let mut iter = u.inputs.iter();
                let first = iter
                    .next()
                    .ok_or_else(|| LoweringError::InvalidExpression("empty union".into()))?;
                let first_expr = self.lower_plan(first)?;
                iter.try_fold(first_expr, |left, right_plan| {
                    Ok(Unresolved::SetOp {
                        kind: RelationalSetOpKind::Union,
                        all: true,
                        left: Rc::new(left),
                        right: Rc::new(self.lower_plan(right_plan)?),
                    })
                })
            }
            LogicalPlan::Window(window) => self.lower_window(window),
            LogicalPlan::Join(join) => self.lower_join(join),
            LogicalPlan::Subquery(_) => Err(LoweringError::UnsupportedFeature("subquery".into())),
            LogicalPlan::SubqueryAlias(alias) => {
                // An alias over a table re-qualifies the scan's columns with the
                // alias (so `a.col` / `b.col` in a self-join disambiguate).
                match alias.input.as_ref() {
                    LogicalPlan::TableScan(scan) => {
                        self.scan_source(&scan.table_name.to_string(), &alias.alias.to_string())
                    }
                    // A *derived table* / inline view — `FROM (SELECT …) t`, the
                    // SQL counterpart of PromQL function nesting (an aggregate
                    // over an aggregate, a filter over a derived aggregate, …).
                    // Lower the inner plan, then re-qualify its output columns
                    // with the alias so `t.col` resolves to *this* relation — and,
                    // critically, so a join over two derived tables disambiguates
                    // its keys instead of both binding to the first bare-name
                    // match (issue ProjectASAP/ASAPPlanner#66). The inner column *names* are unchanged;
                    // only the qualifier is stamped.
                    other => {
                        let alias_name = alias.alias.to_string();
                        match self.lower_plan(other)? {
                            // The derived SELECT list already lowered to a
                            // Projection — stamp the alias onto it, no extra node.
                            Unresolved::Project { cols, child, .. } => Ok(Unresolved::Project {
                                cols,
                                qualifier: Some(alias_name),
                                child,
                            }),
                            // Otherwise (e.g. a `LIMIT` or `DISTINCT` sub-plan) wrap
                            // in an identity projection that re-qualifies each
                            // output column. Names come from the sub-plan's schema.
                            inner => {
                                let cols = alias
                                    .input
                                    .schema()
                                    .fields()
                                    .iter()
                                    .map(|f| ProjectItem {
                                        alias: Some(f.name().clone()),
                                        expr: Scalar::Column(ColumnRef::Named(f.name().clone())),
                                    })
                                    .collect();
                                Ok(Unresolved::Project {
                                    cols,
                                    qualifier: Some(alias_name),
                                    child: Rc::new(inner),
                                })
                            }
                        }
                    }
                }
            }
            other => Err(LoweringError::UnsupportedFeature(format!(
                "plan node: {}",
                other.display()
            ))),
        }
    }

    /// `WHERE` — a conjunction of ordinary predicates plus, possibly, subquery
    /// predicates (issue ProjectASAP/ASAPPlanner#111).
    ///
    /// A trailing window on a bare table `Scan`'s time index
    /// ([`trailing_window_of_scan`]) becomes a range `TimeRange` over that
    /// `Scan`; a fixed range on it ([`fixed_range_of_scan`]) a range
    /// `TimeRange` over a `TimeShift` anchored at the range's end, over that
    /// `Scan`. The other ordinary conjuncts stay one predicate, folded onto a
    /// bare `Scan` (`filter_or_fold`). A subquery conjunct — `c IN (SELECT …)`, `EXISTS
    /// (…)`, `x > (SELECT …)` — is a row filter whose predicate reads another
    /// operator (`UnresolvedScalar::InSubquery` / `Exists` /
    /// `ScalarSubquery`); each one becomes its own `Filter` **above** the
    /// ordinary predicate, so the shared `canonicalize` pass can turn it into
    /// the join it is without having to peel it out of a conjunction or off
    /// a `Scan` (it only lifts subqueries out of `Filter` / `Project`). A
    /// semi-join only ever drops left rows, so the two orders agree.
    ///
    /// The one subquery shape still lowered to a join here is a *correlated*
    /// `EXISTS`: its correlation references both sides, which only a join
    /// predicate can bind (a subquery referenced from a scalar position is
    /// resolved as a root in its own scope).
    fn lower_filter(&self, filter: &logical_expr::Filter) -> Result<Unresolved, LoweringError> {
        let (subqueries, mut residual): (Vec<_>, Vec<_>) = split_conjunction(&filter.predicate)
            .into_iter()
            .partition(|e| reads_subquery(e));

        let input = self.lower_plan(&filter.input)?;
        // A trailing window on the table's time column is the query's
        // lookback: a range `TimeRange` over the `Scan`, as PromQL's `m[w]`.
        // Only when no other conjunct reads `now()`: such a condition would
        // be evaluated per tumbling window and at ingestion time once the window is a
        // `TimeRange`, and would select other rows there.
        let other_reads_now = |window: &[usize]| {
            residual
                .iter()
                .enumerate()
                .any(|(i, e)| !window.contains(&i) && reads_now(e))
                || subqueries.iter().any(|e| reads_now(e))
        };
        // Two constant bounds on it are a fixed range `(start, end]`: the
        // same window under `@ end`, as PromQL's `m[w] @ T`, whose result
        // does not depend on the evaluation time. A trailing window ending
        // before `now()` is shifted back, as PromQL's `m[w] offset d`.
        let window = match trailing_window_of_scan(&input, &residual, self.exact_bounds) {
            Some((indices, window)) => Some((
                indices,
                window.range_ms,
                TimeShift {
                    offset_ms: window.end_offset_ms as i64,
                    at: None,
                },
                window.boundary_rows_approximated,
            )),
            None => fixed_range_of_scan(&input, &residual).map(|(indices, (start_ms, end_ms))| {
                let width_ms = end_ms.abs_diff(start_ms);
                let at = Some(AtModifier::Timestamp(end_ms));
                (indices, width_ms, TimeShift { offset_ms: 0, at }, false)
            }),
        }
        .filter(|(indices, ..)| !other_reads_now(indices))
        .map(|(mut indices, width_ms, shift, approximated)| {
            if approximated {
                self.boundary_rows_approximated.set(true);
            }
            indices.sort_unstable();
            for index in indices.into_iter().rev() {
                residual.remove(index);
            }
            (Duration::from_millis(width_ms), shift)
        });
        let mut node = match conjunction(residual.into_iter().cloned()) {
            Some(pred) => filter_or_fold(self.lower_expr(&pred)?, input),
            None => input,
        };
        if let Some((range, shift)) = window {
            if !shift.is_identity() {
                node = Unresolved::TimeShift {
                    shift,
                    child: Rc::new(node),
                };
            }
            node = Unresolved::TimeRange {
                range,
                kind: TimeRangeKind::Range,
                child: Rc::new(node),
            };
        }
        for sq in subqueries {
            node = match sq {
                Expr::Exists(ex) if !ex.subquery.outer_ref_columns.is_empty() => {
                    self.lower_correlated_exists(ex, node)?
                }
                other => Unresolved::Filter {
                    pred: Predicate(self.lower_expr(other)?),
                    child: Rc::new(node),
                },
            };
        }
        Ok(node)
    }

    /// `[NOT] EXISTS (SELECT … WHERE inner.k = outer.k)` → a semi- / anti-join
    /// on the correlation predicate (issue ProjectASAP/ASAPPlanner#111).
    fn lower_correlated_exists(
        &self,
        ex: &logical_expr::expr::Exists,
        left: Unresolved,
    ) -> Result<Unresolved, LoweringError> {
        let kind = if ex.negated {
            JoinKind::Anti
        } else {
            JoinKind::Semi
        };
        // A semi-join discards the right side's columns, and `SELECT 1` projects
        // the correlation columns away — so drop the subquery's projections and
        // join against what they sit on.
        let mut inner = ex.subquery.subquery.as_ref();
        while let LogicalPlan::Projection(p) = inner {
            inner = &p.input;
        }
        // Lift the correlated conjuncts out of the subquery's filter; they are
        // the join predicate. Whatever is left stays an ordinary inner filter.
        let (inner, correlation) = split_correlation(inner)?;
        let right = self.lower_plan(&inner)?;
        let pred = match correlation {
            Some(e) => Predicate(self.lower_expr(&e)?),
            None => Predicate(Scalar::Literal(ScalarValue::Boolean(true))),
        };
        Ok(Unresolved::Join {
            kind,
            pred,
            left: Rc::new(left),
            right: Rc::new(right),
        })
    }

    /// `VALUES (…), (…)` — one row per values row, typed by DataFusion's
    /// declared schema. Row expressions have no input-column scope.
    fn lower_values(&self, values: &logical_expr::Values) -> Result<Unresolved, LoweringError> {
        let rows = values
            .values
            .iter()
            .map(|row| row.iter().map(|e| self.lower_expr(e)).collect())
            .collect::<Result<Vec<Vec<_>>, LoweringError>>()?;
        let fields = values
            .schema
            .fields()
            .iter()
            .map(|f| {
                Ok(asap_types::ir::schema::Field::plain(
                    f.name().clone(),
                    arrow_to_dtype(f.data_type())?,
                    f.is_nullable(),
                ))
            })
            .collect::<Result<Vec<_>, LoweringError>>()?;
        Ok(Unresolved::Values {
            rows,
            schema: Schema {
                fields,
                time_index: None,
                unique_keys: vec![],
                closed: true,
            },
        })
    }

    /// Table leaf — carries the catalog's resolved schema directly on `Scan`
    /// (`schema: Some(_)`), so `resolve_root`'s schema resolver doesn't need to
    /// usage-derive it (SQL is never schemaless). Projection pushdown is left
    /// to the enclosing `Project` (DataFusion's unoptimized plan sets no
    /// projection).
    fn lower_table_scan(
        &self,
        scan: &logical_expr::TableScan,
    ) -> Result<Unresolved, LoweringError> {
        let table = scan.table_name.to_string();
        self.scan_source(&table, &table)
    }

    /// A `Scan` over catalog table `table`, its columns qualified by
    /// `qualifier` (the table name, or an alias from a `SubqueryAlias`) so
    /// `Qualified` column refs resolve to the right side across a join.
    fn scan_source(&self, table: &str, qualifier: &str) -> Result<Unresolved, LoweringError> {
        let schema = self
            .catalog
            .tables
            .get(table)
            .ok_or_else(|| LoweringError::TableNotFound(table.to_string()))?;
        Ok(Unresolved::Scan {
            source: Source::Table {
                table_ref: table.to_string(),
            },
            predicates: vec![],
            schema: Some(Schema {
                // Catalog-backed: the table's columns are fully declared → closed.
                closed: true,
                ..schema.clone()
            }),
            qualifier: Some(qualifier.to_string()),
        })
    }

    /// ⋈ — equijoin. The `on` key pairs become `left = right` comparisons,
    /// AND-ed with any non-equi `filter`, into the join predicate — still
    /// name-based here (like a `WHERE`); `resolve_root` derives the
    /// concatenated output schema downstream. Semi/anti/mark joins have no
    /// canonical counterpart yet and are rejected.
    fn lower_join(&self, join: &logical_expr::Join) -> Result<Unresolved, LoweringError> {
        let kind = match join.join_type {
            JoinType::Inner => JoinKind::Inner,
            JoinType::Left => JoinKind::Left,
            JoinType::Right => JoinKind::Right,
            JoinType::Full => JoinKind::Full,
            other => {
                return Err(LoweringError::UnsupportedFeature(format!(
                    "join type: {other:?}"
                )))
            }
        };
        let mut conjuncts = join
            .on
            .iter()
            .map(|(l, r)| self.compare(l, CompareOpKind::Eq, r))
            .collect::<Result<Vec<_>, LoweringError>>()?;
        if let Some(filter) = &join.filter {
            conjuncts.push(self.lower_expr(filter)?);
        }
        let pred = Predicate(match conjuncts.len() {
            // No condition (a CROSS JOIN) is unconditionally true.
            0 => Scalar::Literal(ScalarValue::Boolean(true)),
            1 => conjuncts.pop().unwrap(),
            _ => Scalar::BoolAnd(conjuncts),
        });
        Ok(Unresolved::Join {
            kind,
            pred,
            left: Rc::new(self.lower_plan(&join.left)?),
            right: Rc::new(self.lower_plan(&join.right)?),
        })
    }

    /// `func(args) OVER (PARTITION BY … ORDER BY … ROWS/RANGE BETWEEN …)`. One
    /// window function per plan node.
    fn lower_window(&self, window: &logical_expr::Window) -> Result<Unresolved, LoweringError> {
        if window.window_expr.len() > 1 {
            return Err(LoweringError::UnsupportedFeature(format!(
                "multiple window functions in one plan node (got {}); split them",
                window.window_expr.len()
            )));
        }
        let child = Rc::new(self.lower_plan(&window.input)?);
        let first = window
            .window_expr
            .first()
            .ok_or_else(|| LoweringError::InvalidExpression("empty window expression".into()))?;
        let first = match first {
            Expr::Alias(alias) => alias.expr.as_ref(),
            other => other,
        };
        let Expr::WindowFunction(wf) = first else {
            return Err(LoweringError::InvalidExpression(
                "expected a window function in Window plan node".into(),
            ));
        };
        // The window IR has no slot for these modifiers; dropping them would
        // compute a different function.
        if wf.params.filter.is_some()
            || wf.params.distinct
            || matches!(
                wf.params.null_treatment,
                Some(logical_expr::expr::NullTreatment::IgnoreNulls)
            )
        {
            return Err(LoweringError::UnsupportedFeature(
                "FILTER, DISTINCT or IGNORE NULLS on a window function".into(),
            ));
        }
        let func = lower_window_func_kind(&wf.fun)?;
        let mut args = wf
            .params
            .args
            .iter()
            .map(|e| self.lower_expr(e))
            .collect::<Result<Vec<_>, _>>()?;
        // Nth_value: lift N from the (literal) 2nd arg, keep only the column.
        let func = if matches!(func, WindowFuncKind::NthValue(None)) {
            let n = match args.get(1) {
                Some(Scalar::Literal(ScalarValue::Int64(n))) if *n > 0 => *n as u64,
                other => {
                    return Err(LoweringError::InvalidExpression(format!(
                        "NTH_VALUE requires a positive integer literal 2nd arg, got {other:?}"
                    )))
                }
            };
            args.truncate(1);
            WindowFuncKind::NthValue(Some(n))
        } else {
            func
        };
        let partition_by = wf
            .params
            .partition_by
            .iter()
            .map(expr_to_group_ref)
            .collect::<Result<Vec<_>, _>>()?;
        let order_by = wf
            .params
            .order_by
            .iter()
            .map(|s| {
                self.lower_expr(&s.expr).map(|expr| SortKey {
                    expr,
                    ascending: s.asc,
                    nulls_first: s.nulls_first,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let frame = lower_window_frame(&wf.params.window_frame)?;
        // The window plan's schema is `[input fields …, window output]`; the last
        // field is the window column's name (what an enclosing Project references).
        let output_name = window
            .schema
            .fields()
            .last()
            .map(|f| f.name().clone())
            .unwrap_or_else(|| "window".into());
        Ok(Unresolved::SQLWindowFunc {
            func,
            args,
            partition_by: partition_by.into(),
            order_by,
            frame: Some(frame),
            output_name,
            child,
        })
    }

    fn lower_projection(
        &self,
        proj: &logical_expr::Projection,
    ) -> Result<Unresolved, LoweringError> {
        if let Some(bridge) = planning_bridge(proj)? {
            let input = self.lower_plan(&proj.input)?;
            return Ok(match bridge {
                PlanningBridge::PromqlSubquery { range, resolution } => {
                    let child = Rc::new(self.temporal_bridge_projection(proj, input)?);
                    Unresolved::PromqlSubquery {
                        range,
                        resolution: Some(resolution),
                        child,
                    }
                }
                PlanningBridge::HistogramQuantile { q } => Unresolved::Aggregate {
                    // The marker is the projection's only column: one histogram.
                    reduction: Reduction::Reduce(GroupKeys::none()),
                    measures: vec![AggIntent::HistogramQuantile {
                        q,
                        le: ColumnRef::Named("le".into()),
                    }],
                    output_names: vec!["value".into()],
                    filters: vec![],
                    having: None,
                    child: Rc::new(input),
                },
            });
        }
        let child = Rc::new(self.lower_plan(&proj.input)?);
        let temporal_input = plan_has_temporal_aggregate(&proj.input);
        let cols = proj
            .expr
            .iter()
            .map(|e| match e {
                Expr::Alias(a) => {
                    let expr = if temporal_input && is_temporal_output_column(&a.expr) {
                        Scalar::Column(ColumnRef::Named("value".into()))
                    } else {
                        self.lower_expr(&a.expr)?
                    };
                    Ok::<ProjectItem, LoweringError>(ProjectItem {
                        expr,
                        alias: Some(a.name.clone()),
                    })
                }
                _ => {
                    let expr = if temporal_input && is_temporal_output_column(e) {
                        Scalar::Column(ColumnRef::Named("value".into()))
                    } else {
                        self.lower_expr(e)?
                    };
                    Ok::<ProjectItem, LoweringError>(ProjectItem { expr, alias: None })
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Unresolved::Project {
            cols,
            qualifier: None,
            child,
        })
    }

    fn lower_aggregate(&self, agg: &logical_expr::Aggregate) -> Result<Unresolved, LoweringError> {
        let input = self.lower_plan(&agg.input)?;
        // Each measure's row predicate (`FILTER (WHERE …)`, or the NULL-skip
        // a `count(expr)` implies), read off the original typed expression
        // before derived-column rewriting erases the argument's nullability.
        let measure_filters = agg
            .aggr_expr
            .iter()
            .map(|e| measure_filter(e, agg.input.schema()))
            .collect::<Result<Vec<_>, LoweringError>>()?;

        if agg.aggr_expr.iter().any(is_temporal_aggregate) {
            if measure_filters.iter().any(Option::is_some) {
                return Err(LoweringError::UnsupportedFeature(
                    "FILTER on an ASAP temporal aggregate".into(),
                ));
            }
            return self.lower_temporal_aggregate(agg, input);
        }

        // `GROUPING SETS`/`ROLLUP`/`CUBE` emit several grouping levels from one
        // scan. `Aggregate.by` is a single key set, so each level becomes its own
        // `Aggregate` and they are merged (issue ProjectASAP/ASAPPlanner#118).
        if let Some(gs) = agg.group_expr.iter().find_map(as_grouping_set) {
            if measure_filters.iter().any(Option::is_some) {
                return Err(LoweringError::UnsupportedFeature(
                    "FILTER on a measure inside a multi-level grouping".into(),
                ));
            }
            return self.lower_grouping_sets(agg, gs, input);
        }

        // `Aggregate.by` and the reducers index *columns*, so a grouping or
        // reducer expression (`GROUP BY date_trunc(…)`, `SUM(a * 8)`) has no
        // slot. Materialize each one as a derived column in a `Project` beneath
        // the aggregate, then group/reduce over that column (issue ProjectASAP/ASAPPlanner#110).
        let mut derived = DerivedCols::new(self);

        // DataFusion strips `AS m` from a grouping expression, so the aggregate
        // schema's field name is what the enclosing Projection references —
        // the derived column has to carry exactly that name.
        let group_names: Vec<String> = agg
            .schema
            .fields()
            .iter()
            .take(agg.group_expr.len())
            .map(|f| f.name().to_string())
            .collect();

        let mut keys = Vec::with_capacity(agg.group_expr.len());
        for (i, e) in agg.group_expr.iter().enumerate() {
            match unalias(e) {
                Expr::Column(_) => {
                    derived.passthrough(e)?;
                    keys.push(expr_to_group_ref(e)?);
                }
                other => {
                    let name = group_names
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| other.to_string());
                    derived.materialize(name.clone(), self.lower_expr(other)?)?;
                    keys.push(ColumnRef::Named(name));
                }
            }
        }

        // Reducer arguments get the same treatment; `rewrite_agg` returns the
        // aggregate with its argument repointed at the derived column.
        let aggr_expr = agg
            .aggr_expr
            .iter()
            .map(|e| derived.rewrite_agg(e, agg.input.schema()))
            .collect::<Result<Vec<_>, LoweringError>>()?;
        // A measure filter reads the aggregate's input rows, so the columns
        // it names must survive any derived-column `Project` inserted below.
        for column in measure_filters.iter().flatten().flat_map(Expr::column_refs) {
            derived.passthrough(&Expr::Column(column.clone()))?;
        }

        let child = Rc::new(derived.wrap(input)?);
        // DataFusion names the aggregate outputs in its own schema (e.g.
        // "sum(metrics.bytes)") — the same names the enclosing Projection
        // references. The schema is [group fields …, aggregate fields …], so
        // skip the group fields and thread the rest straight through as
        // `Aggregate.output_names`, letting that Projection resolve them.
        let output_names: Vec<String> = agg
            .schema
            .fields()
            .iter()
            .skip(agg.group_expr.len())
            .map(|f| f.name().to_string())
            .collect();
        let measures = aggr_expr
            .iter()
            .map(lower_agg_intent)
            .collect::<Result<Vec<_>, LoweringError>>()?;
        // Empty when nothing is filtered — the one canonical unfiltered shape.
        let filters = if measure_filters.iter().any(Option::is_some) {
            measure_filters
                .iter()
                .map(|f| {
                    f.as_ref()
                        .map(|f| Ok(Predicate(self.lower_expr(f)?)))
                        .transpose()
                })
                .collect::<Result<Vec<_>, LoweringError>>()?
        } else {
            Vec::new()
        };
        Ok(Unresolved::Aggregate {
            // SQL `GROUP BY` is always an inclusion list, never PromQL's
            // `without(...)` exclusion form — and always a genuine reduction,
            // never `PerEntity` (there's no windowed/subquery-child concept
            // in SQL for that to apply to).
            reduction: Reduction::Reduce(GroupKeys::by(keys)),
            measures,
            output_names,
            filters,
            having: None,
            child,
        })
    }

    fn lower_temporal_aggregate(
        &self,
        agg: &logical_expr::Aggregate,
        input: Unresolved,
    ) -> Result<Unresolved, LoweringError> {
        if agg.aggr_expr.len() != 1 {
            return Err(LoweringError::UnsupportedFeature(
                "an ASAP temporal aggregate cannot share an Aggregate node with another reducer"
                    .into(),
            ));
        }
        let Expr::AggregateFunction(call) = unalias(&agg.aggr_expr[0]) else {
            unreachable!("is_temporal_aggregate accepted a non-aggregate expression")
        };
        let name = call.func.name().to_lowercase();
        let [value, timestamp, window] = call.params.args.as_slice() else {
            unreachable!("ASAP temporal UDAF signatures require exactly three arguments")
        };

        let value_ref = reducer_col(&name, std::slice::from_ref(value))?;
        let timestamp_ref = reducer_col(&name, std::slice::from_ref(timestamp))?;
        let Expr::Literal(window, _) = unalias(window) else {
            return Err(LoweringError::InvalidExpression(format!(
                "{name} window_ms must be a positive integer literal"
            )));
        };
        let window_ms = scalar_positive_u64(window).ok_or_else(|| {
            LoweringError::InvalidExpression(format!(
                "{name} window_ms must be a positive integer literal"
            ))
        })?;

        let input_schema = resolve_root(&input)?.schema.clone();
        let timestamp_id = resolve_column_ref(&timestamp_ref, &input_schema).map_err(|error| {
            LoweringError::InvalidExpression(format!("{name} timestamp argument: {error}"))
        })?;
        if input_schema.time_index != Some(timestamp_id) {
            return Err(LoweringError::InvalidExpression(format!(
                "{name} timestamp argument must name the input schema's time-index column"
            )));
        }
        let value_id = resolve_column_ref(&value_ref, &input_schema).map_err(|error| {
            LoweringError::InvalidExpression(format!("{name} value argument: {error}"))
        })?;
        if value_id == timestamp_id
            || !matches!(
                input_schema.fields[value_id].dtype,
                FieldDataType::Plain(DataType::Int64 | DataType::Float64)
            )
        {
            return Err(LoweringError::InvalidExpression(format!(
                "{name} value argument must name a numeric non-time column"
            )));
        }

        let mut group_ids = Vec::with_capacity(agg.group_expr.len());
        let mut group_refs = Vec::with_capacity(agg.group_expr.len());
        for group in &agg.group_expr {
            let group_ref = expr_to_group_ref(group)?;
            let group_id = resolve_column_ref(&group_ref, &input_schema).map_err(|error| {
                LoweringError::InvalidExpression(format!("{name} GROUP BY column: {error}"))
            })?;
            if group_id == timestamp_id || group_id == value_id {
                return Err(LoweringError::InvalidExpression(format!(
                    "{name} GROUP BY cannot contain its timestamp or value column"
                )));
            }
            if group_ids.contains(&group_id) {
                return Err(LoweringError::InvalidExpression(format!(
                    "{name} GROUP BY contains the same resolved column more than once"
                )));
            }
            group_ids.push(group_id);
            group_refs.push(group_ref);
        }
        // Minimal series-identity contract without adding SQL-only metadata to
        // the shared Schema: a declared row-unique key must contain the time
        // index, and removing that index yields the complete series key. The
        // GROUP BY must match that key exactly. A unique key that omits time is
        // only row identity and proves nothing about time-series continuity.
        let identifies_one_series = input_schema
            .unique_keys
            .iter()
            .filter(|key| key.contains(&timestamp_id))
            .any(|key| {
                let mut series_key: Vec<_> = key
                    .iter()
                    .copied()
                    .filter(|id| *id != timestamp_id)
                    .collect();
                series_key.sort_unstable();
                series_key.dedup();
                let mut grouped = group_ids.clone();
                grouped.sort_unstable();
                series_key == grouped
            });
        if !identifies_one_series {
            return Err(LoweringError::InvalidExpression(format!(
                "{name} GROUP BY must exactly match a declared series identity (a unique key without the time index)"
            )));
        }

        let mut cols = vec![
            ProjectItem {
                alias: Some("ts".into()),
                expr: Scalar::Column(timestamp_ref.clone()),
            },
            ProjectItem {
                alias: Some("value".into()),
                expr: Scalar::Column(value_ref.clone()),
            },
        ];
        for group_ref in group_refs {
            let group_name = named_ref(&group_ref).to_string();
            cols.push(ProjectItem {
                alias: Some(group_name),
                expr: Scalar::Column(group_ref),
            });
        }
        let child = Unresolved::Project {
            cols,
            qualifier: None,
            child: Rc::new(input),
        };
        // The explicit window is a range selector over the series, the same
        // shape PromQL's `rate(m[5m])` lowers to.
        let child = Unresolved::TimeRange {
            range: Duration::from_millis(window_ms),
            kind: TimeRangeKind::Range,
            child: Rc::new(child),
        };
        let intent = match name.as_str() {
            "asap_rate" => AggIntent::Rate,
            "asap_increase" => AggIntent::Increase,

            _ => unreachable!("is_temporal_aggregate admitted {name}"),
        };
        Ok(Unresolved::Aggregate {
            reduction: Reduction::PerEntity,
            measures: vec![intent],
            // One empty name per measure keeps the intent-keyed default.
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: Rc::new(child),
        })
    }

    /// `GROUP BY ROLLUP/CUBE/GROUPING SETS` — multi-level grouping (issue ProjectASAP/ASAPPlanner#118).
    ///
    /// One scan produces several grouping levels; `Aggregate.by` holds a single
    /// key set. So each level becomes its own `Aggregate`, and the levels are
    /// `Concat`ed. A level that omits a key still has to *emit* it — as `NULL`, per
    /// SQL — so each branch is wrapped in a `Project` that reinstates the missing
    /// keys as typed nulls and restores the canonical column order. That keeps
    /// the branches union-compatible, which `Concat` requires (it derives its
    /// schema from the first child).
    ///
    /// `Aggregate.child` is duplicated per level — the same trade
    /// `histogram_quantiles` makes (ProjectASAP/ASAPPlanner#109); a future workload-level reuse pass
    /// could hoist it back into a single producer.
    ///
    /// DataFusion's `__grouping_id` discriminator is dropped: it only exists to
    /// tell a subtotal's `NULL` apart from a data `NULL`, which is observable
    /// solely through `GROUPING(col)` — an aggregate this front end rejects.
    fn lower_grouping_sets(
        &self,
        agg: &logical_expr::Aggregate,
        gs: &logical_expr::GroupingSet,
        input: Unresolved,
    ) -> Result<Unresolved, LoweringError> {
        // DataFusion normalizes every mixed form (`GROUP BY g, ROLLUP(d)`) into a
        // single `GroupingSets`, so one grouping expression is the only shape.
        if agg.group_expr.len() != 1 {
            return Err(LoweringError::UnsupportedFeature(
                "a grouping set alongside plain GROUP BY keys".into(),
            ));
        }

        // `distinct_expr()` is ordered exactly like the aggregate's leading
        // schema fields, which is the column order the enclosing Projection
        // expects. The field after them is `__grouping_id`.
        let distinct = gs.distinct_expr();
        for e in &distinct {
            if !matches!(unalias(e), Expr::Column(_)) {
                return Err(LoweringError::UnsupportedFeature(format!(
                    "non-column key inside a multi-level grouping: {e}"
                )));
            }
        }
        let keys: Vec<(String, DataType)> = agg
            .schema
            .fields()
            .iter()
            .take(distinct.len())
            .map(|f| Ok((f.name().to_string(), arrow_to_dtype(f.data_type())?)))
            .collect::<Result<_, LoweringError>>()?;

        let output_names: Vec<String> = agg
            .schema
            .fields()
            .iter()
            .skip(distinct.len() + 1) // + `__grouping_id`
            .map(|f| f.name().to_string())
            .collect();

        // Reducer arguments still materialize as derived columns (ProjectASAP/ASAPPlanner#110); the
        // grouping keys are plain columns, so they only need carrying through.
        let mut derived = DerivedCols::new(self);
        for e in &distinct {
            derived.passthrough(e)?;
        }
        let aggr_expr = agg
            .aggr_expr
            .iter()
            .map(|e| derived.rewrite_agg(e, agg.input.schema()))
            .collect::<Result<Vec<_>, LoweringError>>()?;
        let measures = aggr_expr
            .iter()
            .map(lower_agg_intent)
            .collect::<Result<Vec<_>, LoweringError>>()?;
        let input = derived.wrap(input)?;

        let branches = expand_grouping_set(gs)
            .iter()
            .map(|level| {
                let level_keys = distinct
                    .iter()
                    .filter(|e| level.contains(e))
                    .map(|e| expr_to_group_ref(e))
                    .collect::<Result<Vec<_>, LoweringError>>()?;
                let aggregate = Unresolved::Aggregate {
                    reduction: Reduction::Reduce(GroupKeys::by(level_keys)),
                    measures: measures.clone(),
                    output_names: output_names.clone(),
                    filters: vec![],
                    having: None,
                    child: Rc::new(input.clone()),
                };
                // Reinstate omitted keys as typed nulls, in canonical order.
                let cols = keys
                    .iter()
                    .zip(&distinct)
                    .map(|((name, dtype), e)| ProjectItem {
                        alias: Some(name.clone()),
                        expr: if level.contains(e) {
                            Scalar::Column(ColumnRef::Named(name.clone()))
                        } else {
                            Scalar::Cast {
                                expr: Box::new(Scalar::Literal(ScalarValue::Null)),
                                to: dtype.clone(),
                                try_cast: false,
                            }
                        },
                    })
                    .chain(output_names.iter().map(|n| ProjectItem {
                        alias: Some(n.clone()),
                        expr: Scalar::Column(ColumnRef::Named(n.clone())),
                    }))
                    .collect();
                Ok(Unresolved::Project {
                    cols,
                    qualifier: None,
                    child: Rc::new(aggregate),
                })
            })
            .collect::<Result<Vec<_>, LoweringError>>()?;

        // `Concat` claims no unique key; see
        // `docs/design/planner/decisions/concat-unique-keys.md`.
        Ok(Unresolved::concat(branches))
    }

    fn lower_sort(&self, sort: &logical_expr::Sort) -> Result<Unresolved, LoweringError> {
        // A count-ranked `ORDER BY … LIMIT k` is the frequency heavy-hitter the
        // `TopK` intent represents, but that promotion now happens in the shared
        // `canonicalize` pass (issue ProjectASAP/ASAPPlanner#34) — the same one both front ends run —
        // so SQL emits a plain `Sort` (+ `Limit`) here and lets canonicalization
        // recognise the count-ranked shape positionally. This removes the gate's
        // alias blind spot (ProjectASAP/ASAPPlanner#20).
        let keys = sort
            .expr
            .iter()
            .map(|s| {
                self.lower_expr(&s.expr).map(|expr| SortKey {
                    expr,
                    ascending: s.asc,
                    nulls_first: s.nulls_first,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Unresolved::Sort {
            keys,
            // SQL `ORDER BY` is a global sort; per-group ranking would come from a
            // window function (`SQLWindowFunc`), not a bare Sort.
            partition_by: GroupKeys::none(),
            child: Rc::new(self.lower_plan(&sort.input)?),
        })
    }

    fn lower_limit(&self, limit: &logical_expr::Limit) -> Result<Unresolved, LoweringError> {
        // Count-ranked `LIMIT k` over a `Sort` is promoted to the heavy-hitter
        // `TopK` by the shared `canonicalize` pass (issue ProjectASAP/ASAPPlanner#34), not here.
        Ok(Unresolved::Limit {
            // No fetch is offset-only.
            n: eval_fetch(&limit.fetch)?,
            offset: eval_fetch(&limit.skip)?.unwrap_or(0),
            partition_by: GroupKeys::none(),
            child: Rc::new(self.lower_plan(&limit.input)?),
        })
    }
}

/// A deliberately explicit marker accepted only in a projection of planning
/// SQL. The marker describes a relation operator, so it is removed rather than
/// lowered to the ordinary scalar `FunctionCall` variant.
enum PlanningBridge {
    PromqlSubquery {
        range: Duration,
        resolution: Duration,
    },
    HistogramQuantile {
        q: f64,
    },
}

fn planning_bridge(
    projection: &logical_expr::Projection,
) -> Result<Option<PlanningBridge>, LoweringError> {
    let mut found = None;
    for expr in &projection.expr {
        let Expr::ScalarFunction(call) = unalias(expr) else {
            continue;
        };
        let name = call.func.name().to_ascii_lowercase();
        let bridge = match name.as_str() {
            "asap_promql_subquery" => {
                let [range, resolution] = call.args.as_slice() else {
                    return Err(LoweringError::InvalidExpression(
                        "asap_promql_subquery requires (range_ms, resolution_ms)".into(),
                    ));
                };
                let range = positive_millis_literal(range, "range_ms")?;
                let resolution = positive_millis_literal(resolution, "resolution_ms")?;
                PlanningBridge::PromqlSubquery { range, resolution }
            }
            "asap_histogram_quantile" => {
                let [q] = call.args.as_slice() else {
                    return Err(LoweringError::InvalidExpression(
                        "asap_histogram_quantile requires one literal quantile".into(),
                    ));
                };
                let q = float_literal(q).ok_or_else(|| {
                    LoweringError::InvalidExpression(
                        "asap_histogram_quantile quantile must be a numeric literal".into(),
                    )
                })?;
                if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                    return Err(LoweringError::InvalidExpression(format!(
                        "asap_histogram_quantile quantile must be finite and in [0,1], got {q}"
                    )));
                }
                PlanningBridge::HistogramQuantile { q }
            }
            _ => continue,
        };
        if found.is_some() {
            return Err(LoweringError::InvalidExpression(
                "a planning projection may contain only one asap_* relation marker".into(),
            ));
        }
        found = Some(bridge);
    }
    if matches!(found, Some(PlanningBridge::HistogramQuantile { .. })) && projection.expr.len() != 1
    {
        return Err(LoweringError::InvalidExpression(
            "asap_histogram_quantile must be the projection's only expression".into(),
        ));
    }
    Ok(found)
}

/// Rebuild the SQL projection around the relation sampled by the temporal
/// marker. The marker's alias names the existing child column that occupies
/// its output slot (`... asap_promql_subquery(...) AS value ...`). This makes
/// the bridge schema-preserving without silently retaining columns that SQL
/// projected away.
impl SqlLowerer<'_> {
    fn temporal_bridge_projection(
        &self,
        projection: &logical_expr::Projection,
        child: Unresolved,
    ) -> Result<Unresolved, LoweringError> {
        let cols = projection
            .expr
            .iter()
            .map(|expr| {
                if let Expr::ScalarFunction(call) = unalias(expr) {
                    if call
                        .func
                        .name()
                        .eq_ignore_ascii_case("asap_promql_subquery")
                    {
                        let Expr::Alias(alias) = expr else {
                            return Err(LoweringError::InvalidExpression(
                                "asap_promql_subquery must have an alias naming its child value column"
                                    .into(),
                            ));
                        };
                        return Ok(ProjectItem {
                            expr: Scalar::Column(ColumnRef::Named(alias.name.clone())),
                            alias: Some(alias.name.clone()),
                        });
                    }
                }
                match expr {
                    Expr::Alias(alias) => Ok(ProjectItem {
                        expr: self.lower_expr(&alias.expr)?,
                        alias: Some(alias.name.clone()),
                    }),
                    other => Ok(ProjectItem {
                        expr: self.lower_expr(other)?,
                        alias: None,
                    }),
                }
            })
            .collect::<Result<Vec<_>, LoweringError>>()?;
        Ok(Unresolved::Project {
            cols,
            qualifier: None,
            child: Rc::new(child),
        })
    }
}

fn positive_millis_literal(expr: &Expr, argument: &str) -> Result<Duration, LoweringError> {
    let millis = match unalias(expr) {
        Expr::Literal(DfScalarValue::Int64(Some(value)), _) if *value > 0 => *value as u64,
        Expr::Literal(DfScalarValue::UInt64(Some(value)), _) if *value > 0 => *value,
        Expr::Literal(DfScalarValue::Int32(Some(value)), _) if *value > 0 => *value as u64,
        other => {
            return Err(LoweringError::InvalidExpression(format!(
                "{argument} must be a positive integer millisecond literal, got {other}"
            )))
        }
    };
    Ok(Duration::from_millis(millis))
}

fn float_literal(expr: &Expr) -> Option<f64> {
    match unalias(expr) {
        Expr::Literal(DfScalarValue::Float64(Some(value)), _) => Some(*value),
        Expr::Literal(DfScalarValue::Float32(Some(value)), _) => Some(*value as f64),
        Expr::Literal(DfScalarValue::Int64(Some(value)), _) => Some(*value as f64),
        Expr::Literal(DfScalarValue::UInt64(Some(value)), _) => Some(*value as f64),
        Expr::Literal(DfScalarValue::Int32(Some(value)), _) => Some(*value as f64),
        _ => None,
    }
}

// ── ClickHouse-builtin compatibility, taught to DataFusion itself ──────────────
//
// Generalized over `asap_sql_function_catalog::CLICKHOUSE_BUILTINS` (issue
// ProjectASAP/ASAPPlanner#225): adding support for one more ClickHouse-only builtin DataFusion
// doesn't know at all is a catalog data entry (name, arity, `RewriteKind`)
// plus, only if its rewrite target is a genuinely new shape, one match arm
// in `ClickHouseBuiltinRewrite::rewrite` below — never a new stub-UDAF
// constructor or a new `FunctionRewrite`-implementing type. `uniqExact`
// (issue ProjectASAP/ASAPPlanner#221) and `countIf` both go through this one mechanism.

/// A stub `AggregateUDF` for one `CLICKHOUSE_BUILTINS` entry, registered
/// purely so DataFusion's planner can resolve the function name during
/// `SqlToRel` conversion (it errors on an unknown function before a rewrite
/// ever gets a chance to run). Every call site is replaced by
/// `ClickHouseBuiltinRewrite` — via the `Analyzer` `lower()` runs after
/// parsing — before physical planning could ever ask this UDAF for an
/// `Accumulator`, so `accumulator` is unreachable for every catalog entry.
fn clickhouse_builtin_stub_udaf(name: &'static str, arity: Arity) -> AggregateUDF {
    // `entropy` is in bits; the other builtins' results are counts or a
    // selected value DataFusion never types further.
    let return_type = if name == "entropy" {
        ArrowDataType::Float64
    } else {
        ArrowDataType::Int64
    };
    AggregateUDF::from(SimpleAggregateUDF::new_with_signature(
        name,
        arity_to_signature(arity),
        return_type,
        Arc::new(move |_| {
            // ponytail: dead code by construction (see doc comment above) —
            // a real accumulator would just reimplement whatever native
            // shape `ClickHouseBuiltinRewrite` rewrites this call to.
            unimplemented!(
                "{name} has no accumulator: every call site is rewritten to a native \
                 DataFusion aggregate before physical planning"
            )
        }),
        vec![],
    ))
}

/// A catalog [`Arity`] as the DataFusion `Signature` a stub UDAF/UDF is
/// registered with — shared by the aggregate stub above and the scalar stub
/// below, since neither wants to model per-argument types, only how many
/// arguments a call may take.
fn arity_to_signature(arity: Arity) -> Signature {
    match arity {
        Arity::Exact(n) => Signature::any(n, Volatility::Immutable),
        Arity::Range { min, max } => Signature::one_of(
            (min..=max).map(TypeSignature::Any).collect(),
            Volatility::Immutable,
        ),
    }
}

// ── ClickHouse scalar-builtin compatibility ─────────────────────────────────
//
// The scalar counterpart of the aggregate mechanism above, but simpler:
// `asap_sql_function_catalog::CLICKHOUSE_SCALAR_BUILTINS` carries no
// `RewriteKind`, because a scalar call needs none. Unlike an aggregate call
// (which must become a real `AggIntent`, hence the rewrite to a native
// DataFusion aggregate shape `lower_agg_intent` can classify), a scalar
// function call in this IR is already deliberately opaque —
// `SqlLowerer::lower_expr`'s `Expr::ScalarFunction` arm lowers *any*
// scalar call generically to `UnresolvedScalar::FunctionCall { name, args }`, with
// zero name-specific logic. So teaching DataFusion's planner to accept a
// ClickHouse scalar builtin's name — a stub `ScalarUDF`, registered below —
// is the entire fix; the existing generic lowering already does the rest.

/// A stub `ScalarUDF` for one `CLICKHOUSE_SCALAR_BUILTINS` entry, registered
/// purely so DataFusion's planner can resolve the function name during
/// `SqlToRel` conversion (it errors on an unknown function otherwise), and so
/// it can keep building the surrounding expression's type from a plausible
/// return type. Unlike `clickhouse_builtin_stub_udaf`, no `FunctionRewrite`
/// ever fires for these — the call survives to `lower_plan` as-is and lowers
/// through the generic `Expr::ScalarFunction` arm — so `invoke`/`invoke_batch`
/// (left at their default, which returns a `NotImplemented` `DataFusionError`)
/// are unreachable for every catalog entry: this front end only ever uses
/// DataFusion for planning/type-checking, never physical execution.
fn clickhouse_scalar_builtin_stub_udf(name: &'static str, arity: Arity) -> ScalarUDF {
    ScalarUDF::from(ClickHouseScalarBuiltinStub {
        name,
        signature: arity_to_signature(arity),
        return_type: clickhouse_scalar_builtin_return_type(name),
    })
}

/// A plausible Arrow return type for one `CLICKHOUSE_SCALAR_BUILTINS` entry —
/// just precise enough that DataFusion's planner can keep building the type
/// of whatever expression the call sits inside (e.g. a `WHERE` predicate
/// wants `Boolean`), not a claim about ClickHouse's actual return type.
/// Real function typing happens downstream, at post-ASAP binding.
fn clickhouse_scalar_builtin_return_type(name: &str) -> ArrowDataType {
    match name {
        // Array(String) in ClickHouse; a plain `Utf8` element list is close
        // enough for planning purposes here.
        "splitbychar" => ArrowDataType::List(Arc::new(datafusion::arrow::datatypes::Field::new(
            "item",
            ArrowDataType::Utf8,
            true,
        ))),
        "todate" => ArrowDataType::Date32,
        // ClickHouse returns UInt8 (0/1), but every corpus use is a boolean
        // predicate — `Boolean` keeps that context type-checking.
        "match" | "startswith" => ArrowDataType::Boolean,
        "tostartofhour"
        | "tostartofweek"
        | "tostartofminute"
        | "tostartoffiveminutes"
        | "tostartofinterval" => {
            ArrowDataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None)
        }
        // 1-based match position, 0 if not found.
        "positioncaseinsensitive" => ArrowDataType::UInt64,
        // Relation markers are removed by `lower_projection`; Float64 merely
        // lets DataFusion type the temporary SELECT list.
        "asap_promql_subquery" | "asap_histogram_quantile" => ArrowDataType::Float64,
        other => unreachable!(
            "{other}: every CLICKHOUSE_SCALAR_BUILTINS entry must have a return type listed here"
        ),
    }
}

/// A stub `ScalarUDFImpl` carrying only what DataFusion's planner needs:
/// name, arity-only [`Signature`], and a fixed return type. `invoke_with_args`
/// returns a `NotImplemented` `DataFusionError` — see
/// [`clickhouse_scalar_builtin_stub_udf`]'s doc for why that is unreachable in
/// practice.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ClickHouseScalarBuiltinStub {
    name: &'static str,
    signature: Signature,
    return_type: ArrowDataType,
}

impl ScalarUDFImpl for ClickHouseScalarBuiltinStub {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[ArrowDataType],
    ) -> datafusion::common::Result<ArrowDataType> {
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(
        &self,
        _args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        Err(datafusion::common::DataFusionError::NotImplemented(
            format!("{} is a planning-only stub", self.name),
        ))
    }
}

// ── ClickHouse window-builtin compatibility ─────────────────────────────────
//
// The window counterpart of the scalar mechanism above: a stub `WindowUDF`
// registered purely so DataFusion's planner accepts the call name during
// `SqlToRel` conversion. No rewrite step follows — `lower_window_func_kind`
// already maps each `asap_sql_function_catalog::CLICKHOUSE_WINDOW_BUILTINS`
// name directly to its own `WindowFuncKind` variant (issue ProjectASAP/ASAPPlanner#267).

/// A stub `WindowUDF` for one `CLICKHOUSE_WINDOW_BUILTINS` entry, registered
/// purely so DataFusion's planner can resolve the function name inside an
/// `OVER (...)` clause. This front end only ever uses DataFusion for
/// planning/type-checking, never physical execution, so
/// `partition_evaluator` (which physical execution alone would call) is
/// unreachable in practice.
fn clickhouse_window_builtin_stub_udwf(name: &'static str, arity: Arity) -> WindowUDF {
    WindowUDF::from(ClickHouseWindowBuiltinStub {
        name,
        signature: arity_to_signature(arity),
    })
}

/// A stub `WindowUDFImpl` carrying only what DataFusion's planner needs:
/// name, arity-only [`Signature`], and a field type derived from the first
/// argument (matching `lag`/`lead`'s own "output type = input type"
/// behavior). `partition_evaluator` is left `unimplemented!()` — see
/// [`clickhouse_window_builtin_stub_udwf`]'s doc for why that is unreachable.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ClickHouseWindowBuiltinStub {
    name: &'static str,
    signature: Signature,
}

impl WindowUDFImpl for ClickHouseWindowBuiltinStub {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> datafusion::common::Result<FieldRef> {
        let dtype = field_args
            .get_input_field(0)
            .map_or(ArrowDataType::Null, |field| field.data_type().clone());
        Ok(Arc::new(Field::new(field_args.name(), dtype, true)))
    }

    fn partition_evaluator(
        &self,
        _partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> datafusion::common::Result<Box<dyn PartitionEvaluator>> {
        let name = self.name;
        unimplemented!(
            "{name} has no partition evaluator: this front end never runs DataFusion's \
             physical planner, only SqlToRel + the unoptimized LogicalPlan"
        )
    }
}

/// Rewrites every `asap_sql_function_catalog::CLICKHOUSE_BUILTINS` call to
/// the native DataFusion aggregate shape its entry's `RewriteKind` names —
/// so a ClickHouse-only builtin DataFusion doesn't know at all becomes an
/// ordinary DataFusion aggregate before the plan ever reaches
/// `lower_agg_intent`, which needs no ClickHouse-specific name of its own.
#[derive(Debug)]
struct ClickHouseBuiltinRewrite;

impl FunctionRewrite for ClickHouseBuiltinRewrite {
    fn name(&self) -> &str {
        "clickhouse builtin -> native DataFusion aggregate"
    }

    fn rewrite(
        &self,
        expr: Expr,
        _schema: &DFSchema,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<Transformed<Expr>> {
        let Expr::AggregateFunction(f) = expr else {
            return Ok(Transformed::no(expr));
        };
        let Some(builtin) = asap_sql_function_catalog::lookup_clickhouse_builtin(f.func.name())
        else {
            return Ok(Transformed::no(Expr::AggregateFunction(f)));
        };
        let rewritten = match builtin.rewrite {
            // No native DataFusion shape to become — leave the call exactly
            // as DataFusion's planner parsed it. `lower_agg_intent` handles
            // the ClickHouse name (`argMax`/`argMin`) directly (issue ProjectASAP/ASAPPlanner#232).
            RewriteKind::PassThrough => return Ok(Transformed::no(Expr::AggregateFunction(f))),
            // `f(args...)` -> `count(args...) DISTINCT` — `lower_agg_intent`
            // already maps `count` + `DISTINCT` to `AggIntent::Cardinality`,
            // at whatever arity the call carries.
            RewriteKind::CountDistinct => AggregateFunction::new_udf(
                count_udaf(),
                f.params.args,
                true,
                f.params.filter,
                f.params.order_by,
                f.params.null_treatment,
            ),
            // `f(cond)` -> `sum(CASE WHEN cond THEN 1 ELSE 0 END)` — see
            // `RewriteKind::CountIfToSum`'s doc; moving the `-If` family onto
            // `Aggregate.filters` (issue ProjectASAP/ASAPPlanner#466) is a follow-up.
            RewriteKind::CountIfToSum => {
                let cond = f.params.args.into_iter().next().expect(
                    "countif's stub signature fixes its arity at 1 -- the planner \
                     already rejected any other argument count before this rewrite runs",
                );
                let indicator = Expr::Case(Case::new(
                    None,
                    vec![(Box::new(cond), Box::new(lit(1i64)))],
                    Some(Box::new(lit(0i64))),
                ));
                AggregateFunction::new_udf(
                    sum_udaf(),
                    vec![indicator],
                    false,
                    f.params.filter,
                    f.params.order_by,
                    f.params.null_treatment,
                )
            }
        };
        Ok(Transformed::yes(Expr::AggregateFunction(rewritten)))
    }
}

// ── Aggregate / group-key helpers ───────────────────────────────────────────────

/// The row predicate one aggregate call carries (issue ProjectASAP/ASAPPlanner#466): its explicit
/// `FILTER (WHERE p)`, plus — for a plain `count(expr)`, which canonical
/// `AggIntent::Count` lowers to a row count that never looks at `expr` — the
/// NULL-skipping SQL gives it. `count(CASE WHEN p THEN x END)` is the
/// conditional-count idiom, so it becomes `p [AND x IS NOT NULL]` rather
/// than the opaque `CASE … IS NOT NULL`; any other nullable argument becomes
/// `expr IS NOT NULL`. `None` when the call updates on every row.
fn measure_filter(expr: &Expr, input: &DFSchema) -> Result<Option<Expr>, LoweringError> {
    let Expr::AggregateFunction(agg_fn) = unalias(expr) else {
        return Ok(None);
    };
    let mut conjuncts: Vec<Expr> = agg_fn.params.filter.iter().map(|f| (**f).clone()).collect();
    let counts_rows = agg_fn.func.name().eq_ignore_ascii_case("count") && !agg_fn.params.distinct;
    if counts_rows {
        for argument in &agg_fn.params.args {
            let nullable = argument
                .nullable(input)
                .map_err(|error| LoweringError::UnsupportedFeature(error.to_string()))?;
            if !nullable {
                continue;
            }
            match conditional_count_arm(argument) {
                Some((when, then)) => {
                    conjuncts.push(when.clone());
                    if then
                        .nullable(input)
                        .map_err(|error| LoweringError::UnsupportedFeature(error.to_string()))?
                    {
                        conjuncts.push(then.clone().is_not_null());
                    }
                }
                None => conjuncts.push(argument.clone().is_not_null()),
            }
        }
    }
    Ok(conjunction(conjuncts))
}

/// `CASE WHEN p THEN x END` (searched, one arm, no `ELSE` or `ELSE NULL`)
/// as `(p, x)`.
fn conditional_count_arm(expr: &Expr) -> Option<(&Expr, &Expr)> {
    let Expr::Case(case) = unalias(expr) else {
        return None;
    };
    if case.expr.is_some() {
        return None;
    }
    let else_is_null = match case.else_expr.as_deref() {
        None => true,
        Some(Expr::Literal(value, _)) => value.is_null(),
        Some(_) => false,
    };
    if !else_is_null {
        return None;
    }
    let [(when, then)] = case.when_then_expr.as_slice() else {
        return None;
    };
    Some((when, then))
}

/// Map a DataFusion aggregate expression directly to the canonical
/// [`AggIntent<ColumnRef>`] — issue ProjectASAP/ASAPPlanner#179's "dedicated function → canonical
/// intent directly" front-end construction, no `AggFunc` intermediate. The
/// name → semantic mapping itself lives in `asap_sql_function_catalog`
/// (issue ProjectASAP/ASAPPlanner#225) as flat data (`NATIVE_FUNCTIONS`); what stays here is
/// call-site logic that isn't a function of the name alone — the DISTINCT
/// modifier rule, the "reducer argument must be a bare column" rule
/// (`reducer_col`) and φ extraction from a literal argument. `resolve_root`
/// resolves `col` to a positional
/// `ColumnId`; the output name (DataFusion's own, e.g.
/// `"sum(metrics.bytes)"`) is threaded separately as `Aggregate.output_names`,
/// not carried here.
fn lower_agg_intent(expr: &Expr) -> Result<AggIntent<ColumnRef>, LoweringError> {
    match expr {
        Expr::Alias(a) => lower_agg_intent(&a.expr),
        Expr::AggregateFunction(agg_fn) => {
            let name = agg_fn.func.name().to_lowercase();
            // ClickHouse's row-selecting `argMax`/`argMin` — `RewriteKind::
            // PassThrough` in the catalog, so the call reaches here under its
            // own name rather than a native DataFusion aggregate. Handled
            // before the `NATIVE_FUNCTIONS` lookup below since neither name
            // is in that table (issue ProjectASAP/ASAPPlanner#232).
            if let Some(intent) = lower_arg_selector(&name, &agg_fn.params.args)? {
                return Ok(intent);
            }
            // `entropy(col)`: a `PassThrough` builtin too. DISTINCT would make
            // every frequency 1, so it is refused like any other reducer's.
            if name == "entropy" {
                if agg_fn.params.distinct {
                    return Err(LoweringError::UnsupportedAggregate(
                        "DISTINCT entropy".into(),
                    ));
                }
                return Ok(AggIntent::FrequencyEntropy {
                    col: Some(reducer_col(&name, &agg_fn.params.args)?),
                });
            }
            let semantic = asap_sql_function_catalog::lookup_native(&name)
                .ok_or_else(|| LoweringError::UnsupportedAggregate(name.clone()))?;
            // The canonical intent algebra has no DISTINCT modifier for the
            // value reducers; only
            // COUNT(DISTINCT) maps (to Cardinality). Reject DISTINCT elsewhere
            // rather than silently lowering `SUM(DISTINCT x)` as `SUM(x)`.
            if agg_fn.params.distinct && !matches!(semantic, AggSemantic::Count) {
                return Err(LoweringError::UnsupportedAggregate(format!(
                    "DISTINCT {name}"
                )));
            }
            // Value reducers (`reducer_col`) require a real column — `SUM(a*b)`
            // is rejected, not silently reduced over a probe column. Quantile
            // and CountDistinct reduce a column too, so they take the same path:
            // `col` is `Option<ColumnId>` once resolved, where `None` means "the
            // PromQL sample value", which a SQL query never has. Taking an
            // expression here would set `col: None` and silently drop it (ProjectASAP/ASAPPlanner#115).
            let col = |args: &[Expr]| -> Result<Option<ColumnRef>, LoweringError> {
                reducer_col(&name, args).map(Some)
            };
            Ok(match semantic {
                AggSemantic::Correlation => {
                    if !agg_fn.params.order_by.is_empty() || agg_fn.params.null_treatment.is_some()
                    {
                        return Err(LoweringError::UnsupportedAggregate(
                            "corr with ORDER BY or explicit null treatment".into(),
                        ));
                    }
                    let [left, right] = agg_fn.params.args.as_slice() else {
                        return Err(LoweringError::UnsupportedAggregate(
                            "corr requires two arguments".into(),
                        ));
                    };
                    AggIntent::PearsonCorr {
                        left: expr_to_group_ref(left)?,
                        right: expr_to_group_ref(right)?,
                    }
                }
                // Every argument reaches the intent: `COUNT(DISTINCT a, b)`
                // counts distinct *tuples*, which is a different quantity from
                // the distinct count of either column.
                AggSemantic::Count if agg_fn.params.distinct => match agg_fn.params.args.as_slice()
                {
                    // DataFusion's planner rejects a bare `COUNT(DISTINCT)`
                    // before lowering. Guarded anyway: an empty `cols` is the
                    // PromQL sample-value convention, which SQL never has.
                    [] => {
                        return Err(LoweringError::UnsupportedAggregate(
                            "COUNT(DISTINCT) without an argument".into(),
                        ))
                    }
                    args => AggIntent::Cardinality {
                        cols: args.iter().map(distinct_col).collect::<Result<_, _>>()?,
                    },
                },
                AggSemantic::Count => AggIntent::Count,
                AggSemantic::Sum => AggIntent::Sum {
                    col: col(&agg_fn.params.args)?,
                },
                AggSemantic::Min => AggIntent::Min {
                    col: col(&agg_fn.params.args)?,
                },
                AggSemantic::Max => AggIntent::Max {
                    col: col(&agg_fn.params.args)?,
                },
                AggSemantic::Avg => AggIntent::Avg {
                    col: col(&agg_fn.params.args)?,
                },
                AggSemantic::StdDev { population } => AggIntent::StdDev {
                    col: col(&agg_fn.params.args)?,
                    population,
                },
                AggSemantic::Variance { population } => AggIntent::Variance {
                    col: col(&agg_fn.params.args)?,
                    population,
                },
                // `fixed_q = Some(0.5)` is `median`/`approx_median`. As with
                // `approx_distinct` and `approx_percentile_cont`, the
                // `approx_` prefix does not force an approximation: the
                // sketch-vs-exact choice is the AccuracyTarget's (see
                // `plan::boundary`), so both spellings share one intent
                // (ProjectASAP/ASAPPlanner#111).
                AggSemantic::Quantile { fixed_q } => AggIntent::Quantile {
                    col: col(&agg_fn.params.args)?,
                    q: match fixed_q {
                        Some(q) => Slot::Value(q),
                        // `WITHIN GROUP (ORDER BY x DESC)` reads the
                        // percentile from the top, as DataFusion does.
                        None => match agg_fn.params.order_by.first() {
                            Some(sort) if !sort.asc => {
                                Slot::Value(1.0 - extract_percentile_q(&agg_fn.params.args)?)
                            }
                            _ => Slot::Value(extract_percentile_q(&agg_fn.params.args)?),
                        },
                    },
                },
                AggSemantic::Cardinality => AggIntent::Cardinality {
                    cols: vec![reducer_col(&name, &agg_fn.params.args)?],
                },
            })
        }
        _ => Err(LoweringError::UnsupportedAggregate(format!(
            "measure is not an aggregate function call: {expr}"
        ))),
    }
}

fn temporal_aggregate_name(expr: &Expr) -> Option<String> {
    let Expr::AggregateFunction(call) = unalias(expr) else {
        return None;
    };
    let name = call.func.name().to_lowercase();
    matches!(name.as_str(), "asap_rate" | "asap_increase").then_some(name)
}

fn is_temporal_aggregate(expr: &Expr) -> bool {
    temporal_aggregate_name(expr).is_some()
}

fn is_temporal_output_column(expr: &Expr) -> bool {
    let Expr::Column(col) = unalias(expr) else {
        return false;
    };
    let name = col.name.to_lowercase();
    ["asap_rate(", "asap_increase("]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

fn plan_has_temporal_aggregate(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(agg) => agg.aggr_expr.iter().any(is_temporal_aggregate),
        LogicalPlan::Filter(filter) => plan_has_temporal_aggregate(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => plan_has_temporal_aggregate(&alias.input),
        _ => false,
    }
}

fn named_ref(col: &ColumnRef) -> &str {
    match col {
        ColumnRef::Named(name) | ColumnRef::Qualified { name, .. } => name,
        ColumnRef::SampleValue | ColumnRef::Wildcard => {
            unreachable!("reducer_col only returns named column references")
        }
    }
}

fn scalar_positive_u64(value: &DfScalarValue) -> Option<u64> {
    match value {
        DfScalarValue::Int64(Some(v)) if *v > 0 => Some(*v as u64),
        DfScalarValue::Int32(Some(v)) if *v > 0 => Some(*v as u64),
        DfScalarValue::UInt64(Some(v)) if *v > 0 => Some(*v),
        DfScalarValue::UInt32(Some(v)) if *v > 0 => Some(*v as u64),
        _ => None,
    }
}

/// ClickHouse's row-selecting `argMax(arg, val)` / `argMin(arg, val)` —
/// "return `arg`'s value from the row where `val` is maximal/minimal".
/// `Some(name)` for `"argmax"`/`"argmin"`, `None` for every other name (the
/// caller falls through to the ordinary `NATIVE_FUNCTIONS` path).
///
/// Unlike every existing `AggIntent` reducer (`Sum`/`Min`/`Max`/`Avg`/…),
/// which folds *one* column to a value derived from itself, this is a
/// two-column, row-selecting aggregate: it returns a *different* column's
/// value, selected by which row maximizes/minimizes a second column. No
/// existing `AggIntent` shape fits, and — per its own doc comment's
/// "core only grows for intents ≥2 deployment models actually use" bar —
/// a repo-wide search (PromQL front end, the other SQL dialects, docs) found
/// no second deployment model wanting this shape, so this lowers to
/// `AggIntent::Extension` rather than earning a first-class `ArgMax`/`ArgMin`
/// core variant (issue ProjectASAP/ASAPPlanner#232). Core treats `Extension` opaquely: both columns
/// are kept only as validated bare-column names in `payload` (`reducer_col`'s
/// same "no expression arguments" rule, issue ProjectASAP/ASAPPlanner#115) — they are **not** run
/// through `resolve_agg_intent`'s positional `ColumnRef` -> `ColumnId`
/// binding the way a real reducer's `col` is, since `Extension` carries no
/// typed column field for core to resolve. Shared `arg_selector_columns` validates
/// and resolves those names during aggregate schema derivation, preserving the
/// selected argument's type and nullability for downstream exact execution.
///
/// DerivedCols preserves both bare-column arguments when grouping expressions
/// introduce an intermediate Project. Shared aggregate schema derivation resolves
/// the payload and preserves the selected argument's type and nullability.
fn lower_arg_selector(
    name: &str,
    args: &[Expr],
) -> Result<Option<AggIntent<ColumnRef>>, LoweringError> {
    let ext_kind = match name {
        "argmax" => "arg_max",
        "argmin" => "arg_min",
        _ => return Ok(None),
    };
    let [arg, val] = args else {
        unreachable!(
            "{name}'s stub signature (asap_sql_function_catalog::CLICKHOUSE_BUILTINS) fixes \
             its arity at 2 -- the planner already rejected any other argument count before \
             lower_agg_intent runs"
        );
    };
    let arg_col = reducer_col(name, std::slice::from_ref(arg))?;
    let val_col = reducer_col(name, std::slice::from_ref(val))?;
    Ok(Some(AggIntent::Extension {
        ext_kind: ext_kind.to_string(),
        payload: serde_json::json!({ "arg_col": arg_col, "val_col": val_col }),
    }))
}

/// Fold `pred` directly onto `child.predicates` when `child` is a bare `Scan`
/// (a `WHERE` directly over a table), otherwise wrap it in an ordinary
/// `Filter` — canonical's invariant that a `Filter` never sits directly over a
/// `Scan`. A front end emitting the canonical shape directly is responsible
/// for maintaining that invariant itself (issue ProjectASAP/ASAPPlanner#179).
fn filter_or_fold(pred: Scalar, child: Unresolved) -> Unresolved {
    match child {
        Unresolved::Scan {
            source,
            mut predicates,
            schema,
            qualifier,
        } => {
            predicates.push(Predicate(pred));
            Unresolved::Scan {
                source,
                predicates,
                schema,
                qualifier,
            }
        }
        other => Unresolved::Filter {
            pred: Predicate(pred),
            child: Rc::new(other),
        },
    }
}

/// The rows a trailing window selects at evaluation time `T`, as a
/// `TimeRange` reads them: `(T - end_offset_ms - range_ms, T -
/// end_offset_ms]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TrailingWindow {
    range_ms: u64,
    end_offset_ms: u64,
    /// Whether SQL's bounds select other rows than these on a boundary:
    /// read as `(T - w, T]` without `exact_bounds`, a closed start (`>=`,
    /// `BETWEEN`) leaves out the row at `T - w` and an open end (`<
    /// now()`) takes in the row at `T`.
    boundary_rows_approximated: bool,
}

/// The one conjunct of `conjuncts` that is a trailing window on the time
/// column of `input`, a bare table `Scan` with a time index, as `(the
/// positions of it and of every `time < now()` or `time <= now()` bound,
/// the window)`. The caller also requires that no other conjunct reads
/// `now()`. `None` when `input` is not such a `Scan`, when no conjunct or
/// more than one is a trailing window, or when the bounds select no row.
///
/// A trailing window is `time >= now() - INTERVAL 'w'` (or `>`, or the
/// mirrored `now() - INTERVAL 'w' <= time`), or `time BETWEEN now() -
/// INTERVAL 'w' AND now()`, optionally with an upper bound `time < now()`
/// or `time <= now()`. Without an upper bound the window ends at `T`: rows
/// later than `T` have not arrived when the query is evaluated.
///
/// By default the window is `(T - w, T]`, PromQL's range-selector timing,
/// whatever the bounds' openness, so every form reads the same `w`-wide
/// window and reuses its views: a closed start leaves out the row exactly
/// at `T - w`, and an open end takes in the row exactly at `T`. Those rows
/// are not covered by the query's accuracy target
/// ([`TrailingWindow::boundary_rows_approximated`]).
///
/// With `exact_bounds` its rows are those SQL selects, bound by bound:
/// times are whole milliseconds, so a closed start `T - w` is the open
/// start `T - w - 1 ms` (`BETWEEN` and `>=` read `w + 1 ms`), and an open
/// end `T` is the closed end `T - 1 ms` (`< now()` shifts the window back
/// 1 ms). Neither lines up with views: a `w + 1 ms` window is not tiled
/// by tumbling windows that divide `w`, and a window shifted by 1 ms ends
/// between their boundaries, so both are read from raw rows. Only an open
/// start with no open end (`>`, with an optional `<= now()`) is still `(T
/// - w, T]`.
fn trailing_window_of_scan(
    input: &Unresolved,
    conjuncts: &[&Expr],
    exact_bounds: bool,
) -> Option<(Vec<usize>, TrailingWindow)> {
    let time_column = time_column_of_scan(input)?;
    let mut windows = conjuncts
        .iter()
        .enumerate()
        .filter_map(|(i, e)| Some((i, trailing_window_start(e, time_column)?)));
    let (window, start) = windows.next()?;
    if windows.next().is_some() {
        return None;
    }
    let width_ms = start.width_ms;
    let start_closed = start.bound == TimeBound::Closed;
    let mut positions = vec![window];
    let mut end_open = false;
    for (i, conjunct) in conjuncts.iter().enumerate() {
        if let Some(end) = upper_bound_at_now(conjunct, time_column) {
            positions.push(i);
            end_open |= end == TimeBound::Open;
        }
    }
    if !exact_bounds {
        return Some((
            positions,
            TrailingWindow {
                range_ms: width_ms,
                end_offset_ms: 0,
                boundary_rows_approximated: start_closed || end_open,
            },
        ));
    }
    let range_ms = width_ms + u64::from(start_closed) - u64::from(end_open);
    (range_ms > 0).then_some((
        positions,
        TrailingWindow {
            range_ms,
            end_offset_ms: u64::from(end_open),
            boundary_rows_approximated: false,
        },
    ))
}

/// The name of the time column of `input` when it is a bare table `Scan`
/// with a time index.
fn time_column_of_scan(input: &Unresolved) -> Option<&str> {
    let Unresolved::Scan { schema, .. } = input else {
        return None;
    };
    let schema = schema.as_ref()?;
    Some(&schema.fields.get(schema.time_index?)?.name)
}

/// The fixed range two constant bounds in `conjuncts` state on the time
/// column of `input`, a bare table `Scan` with a time index, as `(the
/// positions of the bounding conjuncts, (start_ms, end_ms))`: the rows with
/// time in `(start_ms, end_ms]`, in ms since the epoch. `None` when `input`
/// is not such a `Scan`, when the conjuncts hold no lower or no upper
/// constant bound on the time column or more than one of either, or when
/// the range is empty.
///
/// The bounds are `time BETWEEN a AND b`, or one lower bound (`time >= a`,
/// `time > a`) and one upper bound (`time <= b`, `time < b`), each possibly
/// mirrored (`a <= time`), with `a` and `b` constant timestamps
/// ([`constant_timestamp_ms`]). Each bound keeps its openness on the ms
/// grid timestamps are stored on ([`constant_time_bounds`]), so the range
/// selects exactly the rows SQL does: `BETWEEN a AND b` is `(a - 1 ms, b]`,
/// `time >= a AND time < b` is `(a - 1 ms, b - 1 ms]`.
///
/// Time is UTC: a datetime string without an offset is read as UTC (one
/// with an offset, `+02:00`, is converted), and a day of `INTERVAL` or
/// `DATEADD` is a fixed 86,400,000 ms, with no time-zone or daylight-saving
/// shift.
fn fixed_range_of_scan(
    input: &Unresolved,
    conjuncts: &[&Expr],
) -> Option<(Vec<usize>, (i64, i64))> {
    let time_column = time_column_of_scan(input)?;
    let (mut lower, mut upper) = (None, None);
    for (position, conjunct) in conjuncts.iter().enumerate() {
        let (start_ms, end_ms) = constant_time_bounds(conjunct, time_column)?;
        for (bound, ms) in [(&mut lower, start_ms), (&mut upper, end_ms)] {
            if let Some(ms) = ms {
                if bound.replace((position, ms)).is_some() {
                    return None;
                }
            }
        }
    }
    let ((lower_position, start_ms), (upper_position, end_ms)) = (lower?, upper?);
    if start_ms >= end_ms {
        return None;
    }
    let mut positions = vec![lower_position, upper_position];
    positions.dedup();
    Some((positions, (start_ms, end_ms)))
}

/// The constant bounds `conjunct` puts on `time_column` on the `(start,
/// end]` grid of a range, in ms since the epoch: `time > a` starts the range
/// at `a`, `time >= a` at `a - 1 ms`; `time <= b` ends it at `b`, `time < b`
/// at `b - 1 ms` (timestamps are whole ms). `BETWEEN a AND b` is inclusive
/// on both ends. `Some((None, None))` for a conjunct that bounds neither,
/// `None` for one that compares the time column with an expression that is
/// not a constant timestamp, so the range is not fixed.
fn constant_time_bounds(conjunct: &Expr, time_column: &str) -> Option<(Option<i64>, Option<i64>)> {
    use logical_expr::Operator as Op;
    let is_time = |e: &Expr| is_column_named(e, time_column);
    let neither = Some((None, None));
    // Where an inclusive or exclusive bound at `ms` starts or ends `(start, end]`.
    let start = |ms: i64, inclusive: bool| ms.checked_sub(i64::from(inclusive));
    let end = |ms: i64, inclusive: bool| ms.checked_sub(i64::from(!inclusive));
    match conjunct {
        Expr::BinaryExpr(b) => {
            // (the bound, whether it is the lower one, whether it is inclusive)
            let (bound, lower, inclusive) = match b.op {
                Op::GtEq | Op::Gt if is_time(&b.left) => (&b.right, true, b.op == Op::GtEq),
                Op::LtEq | Op::Lt if is_time(&b.left) => (&b.right, false, b.op == Op::LtEq),
                Op::LtEq | Op::Lt if is_time(&b.right) => (&b.left, true, b.op == Op::LtEq),
                Op::GtEq | Op::Gt if is_time(&b.right) => (&b.left, false, b.op == Op::GtEq),
                _ => return neither,
            };
            let ms = constant_timestamp_ms(bound)?;
            Some(match lower {
                true => (Some(start(ms, inclusive)?), None),
                false => (None, Some(end(ms, inclusive)?)),
            })
        }
        Expr::Between(b) if !b.negated && is_time(&b.expr) => Some((
            Some(start(constant_timestamp_ms(&b.low)?, true)?),
            Some(end(constant_timestamp_ms(&b.high)?, true)?),
        )),
        _ => neither,
    }
}

/// `expr` as ms since the epoch when it is a constant timestamp on the ms
/// grid: a timestamp literal, a constant cast to a timestamp (a datetime
/// string), or one of them plus or minus a fixed-length interval
/// ([`fixed_interval_ms`]), as `DATEADD(s, -10, '…')` lowers. A literal
/// with a part of a ms is `None`: truncated, it would move the bound.
fn constant_timestamp_ms(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(value, _) => whole_ms(value),
        Expr::Cast(cast) if matches!(cast.field.data_type(), ArrowDataType::Timestamp(..)) => {
            match cast.expr.as_ref() {
                Expr::Literal(value, _) => whole_ms(
                    &value
                        .cast_to(&ArrowDataType::Timestamp(
                            datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                            None,
                        ))
                        .ok()?,
                ),
                other => constant_timestamp_ms(other),
            }
        }
        Expr::BinaryExpr(b) => {
            let (time, interval_ms) = match (
                constant_timestamp_ms(&b.left),
                constant_timestamp_ms(&b.right),
            ) {
                (Some(time), None) => (time, fixed_interval_ms(&b.right)?),
                (None, Some(time)) if b.op == logical_expr::Operator::Plus => {
                    (time, fixed_interval_ms(&b.left)?)
                }
                _ => return None,
            };
            match b.op {
                logical_expr::Operator::Plus => time.checked_add(interval_ms),
                logical_expr::Operator::Minus => time.checked_sub(interval_ms),
                _ => None,
            }
        }
        _ => None,
    }
}

/// A timestamp scalar as ms since the epoch, when it is a whole number of
/// ms; `None` for any other scalar.
fn whole_ms(value: &DfScalarValue) -> Option<i64> {
    match value {
        DfScalarValue::TimestampSecond(Some(s), _) => s.checked_mul(1_000),
        DfScalarValue::TimestampMillisecond(Some(ms), _) => Some(*ms),
        DfScalarValue::TimestampMicrosecond(Some(us), _) => (us % 1_000 == 0).then(|| us / 1_000),
        DfScalarValue::TimestampNanosecond(Some(ns), _) => {
            (ns % 1_000_000 == 0).then(|| ns / 1_000_000)
        }
        _ => None,
    }
}

/// Whether a time bound includes the instant it names: `ts >= t` and `ts
/// <= t` are closed, `ts > t` and `ts < t` open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeBound {
    Open,
    Closed,
}

/// The start of a trailing window: `now() - INTERVAL 'width_ms'`, open
/// (`>`) or closed (`>=`, `BETWEEN`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TrailingWindowStart {
    width_ms: u64,
    bound: TimeBound,
}

/// The bound `conjunct` puts on `time_column` at `now()`: open for `time <
/// now()` (or the mirrored `now() > time`), closed for `time <= now()`;
/// `None` when it is no such bound.
fn upper_bound_at_now(conjunct: &Expr, time_column: &str) -> Option<TimeBound> {
    use logical_expr::Operator as Op;
    let Expr::BinaryExpr(b) = conjunct else {
        return None;
    };
    let bounds = match b.op {
        Op::Lt | Op::LtEq => is_column_named(&b.left, time_column) && is_now(&b.right),
        Op::Gt | Op::GtEq => is_now(&b.left) && is_column_named(&b.right, time_column),
        _ => false,
    };
    bounds.then_some(match b.op {
        Op::Lt | Op::Gt => TimeBound::Open,
        _ => TimeBound::Closed,
    })
}

/// Whether `expr` is the column `name`, under any casts.
fn is_column_named(expr: &Expr, name: &str) -> bool {
    matches!(without_casts(expr), Expr::Column(c) if c.name == name)
}

/// The start of the trailing window `conjunct` states on `time_column`
/// (see [`trailing_window_of_scan`]); `None` when it states none.
fn trailing_window_start(conjunct: &Expr, time_column: &str) -> Option<TrailingWindowStart> {
    use logical_expr::Operator as Op;
    let is_time = |e: &Expr| is_column_named(e, time_column);
    let start = |width_ms, closed: bool| TrailingWindowStart {
        width_ms,
        bound: if closed {
            TimeBound::Closed
        } else {
            TimeBound::Open
        },
    };
    match conjunct {
        Expr::BinaryExpr(b) => match b.op {
            Op::GtEq | Op::Gt if is_time(&b.left) => {
                Some(start(now_minus_interval_ms(&b.right)?, b.op == Op::GtEq))
            }
            Op::LtEq | Op::Lt if is_time(&b.right) => {
                Some(start(now_minus_interval_ms(&b.left)?, b.op == Op::LtEq))
            }
            _ => None,
        },
        Expr::Between(b) if !b.negated && is_time(&b.expr) && is_now(&b.high) => {
            Some(start(now_minus_interval_ms(&b.low)?, true))
        }
        _ => None,
    }
}

/// `w` in ms for `now() - INTERVAL 'w'` with a fixed-length `w > 0`. A
/// month or year has no fixed length, so it is `None`.
fn now_minus_interval_ms(expr: &Expr) -> Option<u64> {
    let Expr::BinaryExpr(b) = without_casts(expr) else {
        return None;
    };
    if b.op != logical_expr::Operator::Minus || !is_now(&b.left) {
        return None;
    }
    u64::try_from(fixed_interval_ms(&b.right)?)
        .ok()
        .filter(|&ms| ms > 0)
}

/// An interval literal's length in ms, when it is fixed: a month or year
/// has no fixed length, so it is `None`, as is a fraction of a ms.
fn fixed_interval_ms(expr: &Expr) -> Option<i64> {
    let Expr::Literal(interval, _) = without_casts(expr) else {
        return None;
    };
    const DAY_MS: i64 = 86_400_000;
    let ms = match interval {
        DfScalarValue::IntervalMonthDayNano(Some(v))
            if v.months == 0 && v.nanoseconds % 1_000_000 == 0 =>
        {
            i64::from(v.days)
                .checked_mul(DAY_MS)?
                .checked_add(v.nanoseconds / 1_000_000)?
        }
        DfScalarValue::IntervalDayTime(Some(v)) => i64::from(v.days)
            .checked_mul(DAY_MS)?
            .checked_add(i64::from(v.milliseconds))?,
        _ => return None,
    };
    Some(ms)
}

/// Whether `now()` / `CURRENT_TIMESTAMP` appears anywhere in `expr`.
fn reads_now(expr: &Expr) -> bool {
    expr.exists(|e| Ok(is_now(e)))
        .expect("the predicate never fails")
}

/// Whether `expr` is `now()` / `CURRENT_TIMESTAMP`, under any casts.
fn is_now(expr: &Expr) -> bool {
    matches!(without_casts(expr), Expr::ScalarFunction(sf)
        if sf.args.is_empty()
            && matches!(sf.func.name().to_ascii_lowercase().as_str(), "now" | "current_timestamp"))
}

/// `expr` without the casts type coercion wraps it in.
fn without_casts(mut expr: &Expr) -> &Expr {
    loop {
        expr = match expr {
            Expr::Cast(c) => &c.expr,
            Expr::TryCast(c) => &c.expr,
            other => return other,
        };
    }
}

/// Whether `expr` reads another operator anywhere inside it (`EXISTS`,
/// `IN (…)`, a scalar subquery).
fn reads_subquery(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_)
        ))
    })
    .expect("the predicate never fails")
}

/// Split a correlated subquery's plan into `(uncorrelated plan, correlation)`.
///
/// The correlation is the conjunction of the filter conjuncts that mention an
/// outer column, rewritten so `outer_ref(t.c)` becomes a plain `t.c` — it then
/// resolves against the join's concatenated `left ++ right` schema, like any
/// other join predicate. Everything else stays an ordinary inner `Filter`.
///
/// An outer reference anywhere but a top-level filter conjunct is rejected: it
/// would need real decorrelation, not a predicate lift.
fn split_correlation(plan: &LogicalPlan) -> Result<(LogicalPlan, Option<Expr>), LoweringError> {
    let LogicalPlan::Filter(filter) = plan else {
        return if plan_has_outer_ref(plan) {
            Err(LoweringError::UnsupportedFeature(
                "correlated subquery whose outer reference is not a filter conjunct".into(),
            ))
        } else {
            Ok((plan.clone(), None))
        };
    };

    let (correlated, inner): (Vec<_>, Vec<_>) = split_conjunction(&filter.predicate)
        .into_iter()
        .partition(|e| expr_has_outer_ref(e));

    let input = filter.input.as_ref();
    if plan_has_outer_ref(input) {
        return Err(LoweringError::UnsupportedFeature(
            "correlated subquery whose outer reference is below its filter".into(),
        ));
    }

    let correlation = conjunction(correlated.into_iter().cloned())
        .map(|e| strip_outer_refs(&e))
        .transpose()?;
    let plan = match conjunction(inner.into_iter().cloned()) {
        Some(pred) => LogicalPlan::Filter(
            logical_expr::Filter::try_new(pred, filter.input.clone())
                .map_err(LoweringError::DataFusion)?,
        ),
        None => input.clone(),
    };
    Ok((plan, correlation))
}

/// Rewrite `outer_ref(t.c)` to `t.c` so the expression resolves against the
/// join's concatenated schema.
fn strip_outer_refs(expr: &Expr) -> Result<Expr, LoweringError> {
    expr.clone()
        .transform(|e| {
            Ok(match e {
                Expr::OuterReferenceColumn(_, col) => Transformed::yes(Expr::Column(col)),
                other => Transformed::no(other),
            })
        })
        .map(|t| t.data)
        .map_err(LoweringError::DataFusion)
}

fn expr_has_outer_ref(expr: &Expr) -> bool {
    let mut found = false;
    expr.apply(|e| {
        if matches!(e, Expr::OuterReferenceColumn(..)) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("infallible visitor");
    found
}

fn plan_has_outer_ref(plan: &LogicalPlan) -> bool {
    let mut found = false;
    plan.apply(|p| {
        if p.expressions().iter().any(expr_has_outer_ref) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("infallible visitor");
    found
}

/// Strip `AS alias` wrappers.
fn unalias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(a) => unalias(&a.expr),
        other => other,
    }
}

/// The `GroupingSet` inside a grouping expression, if any.
fn as_grouping_set(expr: &Expr) -> Option<&logical_expr::GroupingSet> {
    match unalias(expr) {
        Expr::GroupingSet(gs) => Some(gs),
        _ => None,
    }
}

/// The grouping levels a `GroupingSet` stands for, widest first (issue ProjectASAP/ASAPPlanner#118).
///
/// `ROLLUP(a, b)` → `(a,b), (a), ()` — the prefixes.
/// `CUBE(a, b)`   → `(a,b), (a), (b), ()` — the power set.
/// `GROUPING SETS` is already the explicit list.
fn expand_grouping_set(gs: &logical_expr::GroupingSet) -> Vec<Vec<Expr>> {
    match gs {
        logical_expr::GroupingSet::Rollup(exprs) => (0..=exprs.len())
            .rev()
            .map(|n| exprs[..n].to_vec())
            .collect(),
        logical_expr::GroupingSet::Cube(exprs) => {
            // Bitmask descending, so the full set leads and `()` trails.
            (0..(1u32 << exprs.len()))
                .rev()
                .map(|mask| {
                    exprs
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << i) != 0)
                        .map(|(_, e)| e.clone())
                        .collect()
                })
                .collect()
        }
        logical_expr::GroupingSet::GroupingSets(sets) => sets.clone(),
    }
}

/// Derived columns materialized in a `Project` beneath an `Aggregate` (ProjectASAP/ASAPPlanner#110).
///
/// `Aggregate.by` holds positional `ColumnId`s and each reducer holds one input
/// column, so neither can hold an expression. `GROUP BY date_trunc('minute', t)`
/// and `SUM(bytes * 8)` are therefore rewritten to group/reduce over a projected
/// column that carries the expression's value.
///
/// The projection also has to carry through the plain columns the aggregate
/// still references, since a `Project` replaces its child's schema rather than
/// extending it.
struct DerivedCols<'l> {
    lowerer: &'l SqlLowerer<'l>,
    cols: Vec<ProjectItem>,
    /// Whether any column is genuinely derived. Without one the aggregate keeps
    /// its original child, so DAGs that lower today keep their exact shape.
    any: bool,
    /// First same-name-different-value collision, reported only if the
    /// projection is actually inserted (see [`Self::wrap`]).
    collision: Option<String>,
}

impl<'l> DerivedCols<'l> {
    fn new(lowerer: &'l SqlLowerer<'l>) -> Self {
        Self {
            lowerer,
            cols: Vec::new(),
            any: false,
            collision: None,
        }
    }

    /// Add `alias := expr`, or note a collision if `alias` already means
    /// something else. `Project` carries one relation qualifier for all its
    /// columns, so `a.k` and `b.k` cannot both survive it — but that only
    /// matters when a projection gets inserted at all.
    fn push(&mut self, alias: String, expr: Scalar) {
        let existing = self
            .cols
            .iter()
            .find(|c| c.alias.as_deref() == Some(&alias));
        match existing {
            // Same name, same value — one projected column serves both uses.
            Some(e) if e.expr == expr => {}
            Some(_) => {
                self.collision.get_or_insert(alias);
            }
            None => self.cols.push(ProjectItem {
                alias: Some(alias),
                expr,
            }),
        }
    }

    /// A plain column the aggregate references — carried through unchanged.
    fn passthrough(&mut self, expr: &Expr) -> Result<(), LoweringError> {
        let Expr::Column(c) = unalias(expr) else {
            return Ok(());
        };
        self.push(c.name.clone(), self.lowerer.lower_expr(expr)?);
        Ok(())
    }

    /// A genuinely derived column: `alias` now names `expr`'s value.
    fn materialize(&mut self, alias: String, expr: Scalar) -> Result<(), LoweringError> {
        self.any = true;
        self.push(alias, expr);
        Ok(())
    }

    /// Repoint a reducer's argument at a derived column when it is an
    /// expression; otherwise carry its plain input column through.
    fn rewrite_agg(&mut self, expr: &Expr, input: &DFSchema) -> Result<Expr, LoweringError> {
        let Expr::AggregateFunction(agg_fn) = unalias(expr) else {
            return Ok(expr.clone());
        };
        if matches!(
            asap_sql_function_catalog::lookup_native(&agg_fn.func.name().to_lowercase()),
            Some(AggSemantic::Correlation)
        ) {
            // Give each value argument its own projected name, including casts
            // and qualified columns. This retains both inputs and avoids losing
            // relation qualifiers when the projection becomes an unqualified schema.
            let mut rewritten = agg_fn.clone();
            for arg in &mut rewritten.params.args {
                let alias = unalias(arg).to_string();
                self.materialize(alias.clone(), self.lowerer.lower_expr(arg)?)?;
                *arg = Expr::Column(DfColumn::new_unqualified(alias));
            }
            return Ok(Expr::AggregateFunction(rewritten));
        }
        // `COUNT(*)` reduces no column; `agg_col_name` covers bare/aliased/cast
        // columns, so `None` here means the argument really is an expression.
        let counts_rows =
            agg_fn.func.name().eq_ignore_ascii_case("count") && !agg_fn.params.distinct;
        let Some(arg) = agg_fn.params.args.first() else {
            return Ok(expr.clone());
        };
        if counts_rows {
            return Ok(expr.clone());
        }
        // Preserve every additional column dependency (e.g. argMax's ordering
        // column) when an unrelated grouping expression creates a Project.
        // Literal parameters need no source column and remain untouched.
        for argument in agg_fn.params.args.iter().skip(1) {
            self.passthrough(argument)?;
        }
        // A cast that can change values (`CAST(f AS BIGINT)` truncates,
        // `CAST(s AS BIGINT)` parses) or the result type (`SUM(CAST(i AS
        // DOUBLE))` is a float sum) is computed as a derived column; only
        // widening casts that leave the reducer's result unchanged read the
        // bare column, e.g. the int-to-float cast coercion puts under `AVG`.
        let float_result = matches!(
            asap_sql_function_catalog::lookup_native(&agg_fn.func.name().to_lowercase()),
            Some(
                AggSemantic::Avg
                    | AggSemantic::StdDev { .. }
                    | AggSemantic::Variance { .. }
                    | AggSemantic::Quantile { .. }
            )
        );
        // Only a cast directly over a column qualifies: type coercion can wrap
        // a user cast (`avg(CAST(f AS BIGINT))` becomes
        // `CAST(CAST(f AS Int64) AS Float64)`), and the inner one truncates.
        let widening = match unalias(arg) {
            Expr::Cast(c) => {
                matches!(unalias(&c.expr), Expr::Column(_))
                    && is_widening_cast(c, input, float_result)
            }
            _ => true,
        };
        match agg_col_name(&agg_fn.params.args).filter(|_| widening) {
            Some(name) => {
                self.push(name, self.lowerer.lower_expr(arg)?);
                Ok(expr.clone())
            }
            None => {
                let alias = unalias(arg).to_string();
                self.materialize(alias.clone(), self.lowerer.lower_expr(arg)?)?;
                let mut agg_fn = agg_fn.clone();
                agg_fn.params.args[0] = Expr::Column(DfColumn::new_unqualified(alias));
                Ok(Expr::AggregateFunction(agg_fn))
            }
        }
    }

    /// Wrap `input` in the materializing `Project`, or return it untouched when
    /// nothing needed deriving — so a query that lowers today keeps its exact
    /// DAG, and a name collision that the projection would have flattened only
    /// matters once the projection exists.
    fn wrap(self, input: Unresolved) -> Result<Unresolved, LoweringError> {
        if !self.any {
            return Ok(input);
        }
        if let Some(alias) = self.collision {
            return Err(LoweringError::UnsupportedFeature(format!(
                "ambiguous column `{alias}` beneath an expression GROUP BY / \
                 aggregate — alias the relations apart"
            )));
        }
        Ok(Unresolved::Project {
            cols: self.cols,
            qualifier: None,
            child: Rc::new(input),
        })
    }
}

/// Whether `cast` only widens a numeric column within its canonical type
/// (a wider integer, a wider float) — or, when the reducer's result is a float
/// regardless (`float_result`), from integer to float — so the reducer can
/// read the column itself.
fn is_widening_cast(cast: &logical_expr::Cast, input: &DFSchema, float_result: bool) -> bool {
    let Ok(from) = cast.expr.get_type(input) else {
        return false;
    };
    let to = cast.field.data_type();
    let wider = to.primitive_width() >= from.primitive_width();
    (from.is_integer() && to.is_integer() && wider)
        || (from.is_floating() && to.is_floating() && wider)
        || (float_result && from.is_integer() && to.is_floating())
}

/// The first aggregate argument's column name (bare / aliased / cast column),
/// or `None` for `*` / a non-column expression.
fn agg_col_name(args: &[Expr]) -> Option<String> {
    fn col_name(e: &Expr) -> Option<String> {
        match e {
            Expr::Column(c) => Some(c.name.clone()),
            Expr::Alias(a) => col_name(&a.expr),
            Expr::Cast(c) => col_name(&c.expr),
            _ => None,
        }
    }
    args.first().and_then(col_name)
}

/// The single input column of a value reducer (`SUM`/`MIN`/`MAX`/`AVG`/stddev/
/// variance/quantile/count-distinct). Errors if the argument is not a column:
/// the canonical `AggIntent` reduces a column, not an arbitrary expression
/// (`SUM(a*b)`), so silently picking a probe column would compute the wrong
/// result. The qualifier is kept so `SUM(b.x)` over a join reads `b.x`.
fn reducer_col(name: &str, args: &[Expr]) -> Result<ColumnRef, LoweringError> {
    fn col_ref(e: &Expr) -> Option<ColumnRef> {
        match e {
            Expr::Column(_) => expr_to_group_ref(e).ok(),
            Expr::Alias(a) => col_ref(&a.expr),
            Expr::Cast(c) => col_ref(&c.expr),
            _ => None,
        }
    }
    args.first().and_then(col_ref).ok_or_else(|| {
        LoweringError::UnsupportedAggregate(format!("{name} over a non-column expression"))
    })
}

/// One argument of a `COUNT(DISTINCT ...)`. Resolved the way a grouping key is
/// — what is being counted is an identity, and its qualifier has to survive a
/// join (`a.k` vs `b.k`) — but reported as an aggregate restriction, since an
/// aggregate call is what the user wrote.
fn distinct_col(expr: &Expr) -> Result<ColumnRef, LoweringError> {
    expr_to_group_ref(expr).map_err(|_| {
        LoweringError::UnsupportedAggregate(
            "COUNT(DISTINCT ...) over a non-column expression".into(),
        )
    })
}

fn expr_to_group_ref(expr: &Expr) -> Result<ColumnRef, LoweringError> {
    match expr {
        // Preserve the relation qualifier so a GROUP BY / PARTITION BY key over a
        // join (`b.k` vs `a.k`) resolves to the correct side — the same rule the
        // scalar predicate path uses (`lower_expr`).
        Expr::Column(col) => Ok(match &col.relation {
            Some(rel) => ColumnRef::Qualified {
                table: rel.to_string(),
                name: col.name.clone(),
            },
            None => ColumnRef::Named(col.name.clone()),
        }),
        Expr::Alias(a) => expr_to_group_ref(&a.expr),
        other => Err(LoweringError::UnsupportedFeature(format!(
            "non-column GROUP BY expression: {other}"
        ))),
    }
}

fn extract_percentile_q(args: &[Expr]) -> Result<f64, LoweringError> {
    let q = match args.get(1) {
        Some(Expr::Literal(DfScalarValue::Float64(Some(q)), _)) => *q,
        Some(Expr::Literal(DfScalarValue::Float32(Some(q)), _)) => *q as f64,
        _ => {
            return Err(LoweringError::InvalidExpression(
                "percentile value must be a float literal (2nd arg)".into(),
            ))
        }
    };
    if q.is_finite() && (0.0..=1.0).contains(&q) {
        Ok(q)
    } else {
        Err(LoweringError::InvalidExpression(format!(
            "percentile must be in [0, 1], got {q}"
        )))
    }
}

// ── LogicalPlan navigation helpers ──────────────────────────────────────────────

fn eval_fetch(expr_opt: &Option<Box<Expr>>) -> Result<Option<usize>, LoweringError> {
    let Some(e) = expr_opt else {
        return Ok(None);
    };
    match e.as_ref() {
        Expr::Literal(DfScalarValue::Int64(Some(v)), _) if *v >= 0 => Ok(Some(*v as usize)),
        Expr::Literal(DfScalarValue::UInt64(Some(v)), _) => Ok(Some(*v as usize)),
        Expr::Literal(DfScalarValue::Int32(Some(v)), _) if *v >= 0 => Ok(Some(*v as usize)),
        Expr::Literal(v, _) if v.is_null() => Ok(None),
        other => Err(LoweringError::UnsupportedFeature(format!(
            "LIMIT/OFFSET must be a non-negative integer literal, got {other}"
        ))),
    }
}

/// Map a DataFusion window-function definition to the canonical
/// [`WindowFuncKind`].
/// `NthValue` is returned with `None`; `lower_window` fills in `n` from args.
fn lower_window_func_kind(fun: &WindowFunctionDefinition) -> Result<WindowFuncKind, LoweringError> {
    let unsupported = |what: &str, name: &str| {
        LoweringError::UnsupportedFeature(format!("window {what}: {name}"))
    };
    match fun {
        WindowFunctionDefinition::WindowUDF(udf) => match udf.name().to_lowercase().as_str() {
            "row_number" => Ok(WindowFuncKind::RowNumber),
            "rank" => Ok(WindowFuncKind::Rank),
            "dense_rank" => Ok(WindowFuncKind::DenseRank),
            "lag" => Ok(WindowFuncKind::Lag),
            "lead" => Ok(WindowFuncKind::Lead),
            // ClickHouse: frame-respecting variants, not plain Lag/Lead (ProjectASAP/ASAPPlanner#267).
            "laginframe" => Ok(WindowFuncKind::LagInFrame),
            "leadinframe" => Ok(WindowFuncKind::LeadInFrame),
            "first_value" => Ok(WindowFuncKind::FirstValue),
            "last_value" => Ok(WindowFuncKind::LastValue),
            "nth_value" => Ok(WindowFuncKind::NthValue(None)),
            other => Err(unsupported("function", other)),
        },
        WindowFunctionDefinition::AggregateUDF(udf) => match udf.name().to_lowercase().as_str() {
            "sum" => Ok(WindowFuncKind::Sum),
            "avg" | "mean" => Ok(WindowFuncKind::Avg),
            "count" => Ok(WindowFuncKind::Count),
            "min" => Ok(WindowFuncKind::Min),
            "max" => Ok(WindowFuncKind::Max),
            other => Err(unsupported("aggregate", other)),
        },
    }
}

/// Map DataFusion's resolved `WindowFrame` (issue ProjectASAP/ASAPPlanner#268) to the canonical
/// [`WindowFrame`]. DataFusion's planner always fills in the SQL-standard
/// default frame before the logical plan is built, so this never sees an
/// "absent" frame — only `ROWS`/`RANGE`/`GROUPS` with concrete bounds.
/// `GROUPS` is rejected: no query in this repo's SQL corpora uses it, and
/// nothing downstream interprets frame semantics yet, so it isn't worth
/// modelling untested.
fn lower_window_frame(
    frame: &datafusion::logical_expr::WindowFrame,
) -> Result<WindowFrame, LoweringError> {
    let units = match frame.units {
        DfWindowFrameUnits::Rows => WindowFrameUnits::Rows,
        DfWindowFrameUnits::Range => WindowFrameUnits::Range,
        DfWindowFrameUnits::Groups => {
            return Err(LoweringError::UnsupportedFeature(
                "window frame unit: GROUPS".into(),
            ))
        }
    };
    let offset = |v: &DfScalarValue| -> Result<WindowFrameOffset, LoweringError> {
        Ok(match v {
            DfScalarValue::IntervalYearMonth(Some(months)) => WindowFrameOffset::Interval {
                months: *months,
                days: 0,
                nanoseconds: 0,
            },
            DfScalarValue::IntervalDayTime(Some(value)) => WindowFrameOffset::Interval {
                months: 0,
                days: value.days,
                nanoseconds: i64::from(value.milliseconds) * 1_000_000,
            },
            DfScalarValue::IntervalMonthDayNano(Some(value)) => WindowFrameOffset::Interval {
                months: value.months,
                days: value.days,
                nanoseconds: value.nanoseconds,
            },
            // DataFusion 43 keeps every RANGE offset as text: both numeric
            // bounds such as `1.5` and normalized interval literals such as
            // `"1 HOUR"`. Arrow's interval parser accepts bare numbers and
            // interprets them as months, so classify numeric text first.
            DfScalarValue::Utf8(Some(value)) | DfScalarValue::LargeUtf8(Some(value)) => {
                if let Ok(value) = value.parse::<i64>() {
                    WindowFrameOffset::Scalar(ScalarValue::Int64(value))
                } else if let Ok(value) = value.parse::<f64>() {
                    WindowFrameOffset::Scalar(ScalarValue::Float64(value))
                } else {
                    match parse_interval_month_day_nano(value) {
                        Ok(interval) => WindowFrameOffset::Interval {
                            months: interval.months,
                            days: interval.days,
                            nanoseconds: interval.nanoseconds,
                        },
                        Err(_) => WindowFrameOffset::Scalar(scalar_value_to_asap(v)?),
                    }
                }
            }
            _ => WindowFrameOffset::Scalar(scalar_value_to_asap(v)?),
        })
    };
    let bound = |b: &DfWindowFrameBound| -> Result<WindowFrameBound, LoweringError> {
        Ok(match b {
            DfWindowFrameBound::Preceding(v) => WindowFrameBound::Preceding(offset(v)?),
            DfWindowFrameBound::CurrentRow => WindowFrameBound::CurrentRow,
            DfWindowFrameBound::Following(v) => WindowFrameBound::Following(offset(v)?),
        })
    };
    Ok(WindowFrame {
        units,
        start_bound: bound(&frame.start_bound)?,
        end_bound: bound(&frame.end_bound)?,
    })
}

// ── Issue ProjectASAP/ASAPPlanner#225, item 3: DataFusion registry drift detection ────────────────
//
// `asap_sql_function_catalog::NATIVE_FUNCTIONS` is hand-maintained data
// mirroring what DataFusion's own aggregate-function registry resolves. That
// mirror can only silently drift out of sync — a DataFusion version bump
// that adds, renames, or removes a builtin aggregate leaves the catalog
// looking fine while `lower_agg_intent` quietly gains or loses coverage. Of
// the two introspectable sources the issue names, DataFusion's own registry
// is the one with no external dependency: `SessionContext` already lists its
// aggregate UDFs in-process, so the check below builds a real context the
// same way `build_context` does and walks it directly — no live database,
// no new CI infra, just `cargo test`. (ClickHouse's `system.functions` is
// the other source; it needs a live ClickHouse instance, which is handled
// separately by the dev-only `tools/planner/clickhouse/extract_functions.py` script,
// deliberately not wired into this test or into CI.)
/// DataFusion 54 compares unsigned with signed integers (`ROW_NUMBER() <= 5`)
/// by casting both sides to `Decimal128(20, 0)`. Canonical integers are all
/// Int64, so a `Decimal128(_, 0)` cast of an integer is dropped. Any other
/// decimal cast (`CAST(1.5 AS DECIMAL(10, 0))` rounds) stays and is rejected.
fn drop_integer_decimal_widening(plan: LogicalPlan) -> datafusion::common::Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        let rewritten = node.map_expressions(|expr| {
            expr.transform_up(|e| match &e {
                Expr::Cast(c)
                    if matches!(c.field.data_type(), ArrowDataType::Decimal128(_, 0))
                        && c.expr.get_type(&schema).is_ok_and(|t| t.is_integer()) =>
                {
                    Ok(Transformed::yes(c.expr.as_ref().clone()))
                }
                _ => Ok(Transformed::no(e)),
            })
        })?;
        if rewritten.transformed {
            rewritten.map_data(|plan| plan.recompute_schema())
        } else {
            Ok(rewritten)
        }
    })
    .map(|t| t.data)
}

#[cfg(test)]
mod catalog_drift {
    use super::*;

    /// Every aggregate function name DataFusion's planner resolves inside a
    /// context built the same way `build_context` builds one must be
    /// *accounted for* by the catalog: either `lookup_native` maps it to a
    /// canonical semantic, it is one of our own `CLICKHOUSE_BUILTINS` stub
    /// registrations (`build_context` registers those into the very same
    /// context, so they show up here too), or it is explicitly listed in
    /// `KNOWN_UNMAPPED_NATIVE_FUNCTIONS` with a reason.
    ///
    /// This does *not* assert the reverse (that every `NATIVE_FUNCTIONS`
    /// entry is resolvable) — a name that stops resolving after a DataFusion
    /// bump just becomes permanently unreachable dead data, not a lowering
    /// hazard, so it's out of scope for a regression gate. It also does not
    /// try to derive `AggSemantic` from anything DataFusion reports — that
    /// judgment call stays with whoever adds the catalog entry.
    #[test]
    fn every_datafusion_aggregate_name_is_covered_by_the_catalog() {
        let catalog = SqlCatalog::new();
        let ctx = SqlLowerer::new(&catalog)
            .build_context()
            .expect("build_context with an empty table catalog cannot fail");
        let state = ctx.state();
        let mut uncovered: Vec<&str> = state
            .aggregate_functions()
            .keys()
            .map(String::as_str)
            .filter(|name| {
                asap_sql_function_catalog::lookup_native(name).is_none()
                    && asap_sql_function_catalog::lookup_clickhouse_builtin(name).is_none()
                    && !asap_sql_function_catalog::KNOWN_UNMAPPED_NATIVE_FUNCTIONS.contains(name)
            })
            .collect();
        uncovered.sort_unstable();
        assert!(
            uncovered.is_empty(),
            "DataFusion resolves these aggregate names but the catalog doesn't know about them \
             (crates/core/planner/asap-sql-function-catalog/src/lib.rs): {uncovered:?}\n\
             Either add a `NativeFunction` entry mapping each to its `AggSemantic`, or -- if it's \
             a deliberate non-goal (no `AggIntent` shape for it, or it's rejected elsewhere) -- \
             add it to `KNOWN_UNMAPPED_NATIVE_FUNCTIONS` with a reason. This usually means a \
             DataFusion version bump added or renamed a builtin aggregate."
        );
    }

    /// Every `KNOWN_UNMAPPED_NATIVE_FUNCTIONS` entry earns its place by
    /// actually being a name DataFusion resolves today — otherwise it is
    /// stale documentation for a name that no longer exists (e.g. a prior
    /// DataFusion version renamed it), not a real "deliberately not mapped"
    /// decision, and should be removed.
    #[test]
    fn known_unmapped_entries_are_all_real_datafusion_names() {
        let catalog = SqlCatalog::new();
        let ctx = SqlLowerer::new(&catalog)
            .build_context()
            .expect("build_context with an empty table catalog cannot fail");
        let resolved = ctx.state().aggregate_functions().clone();
        for name in asap_sql_function_catalog::KNOWN_UNMAPPED_NATIVE_FUNCTIONS {
            assert!(
                resolved.contains_key(*name),
                "`{name}` is listed in KNOWN_UNMAPPED_NATIVE_FUNCTIONS but DataFusion no longer \
                 resolves it -- remove the stale entry"
            );
        }
    }
}
