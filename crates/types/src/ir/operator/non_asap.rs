//! Ordinary (non-ASAP) query operators: everything a front end emits and
//! everything that survives ASAP optimization unchanged.

use std::rc::Rc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::input::OperatorInput;
use super::node::{Operator, OperatorNode, OperatorResultKind};
use super::tumbling_window_chain::is_time_indexed_state;
use crate::ir::operator::agg_intent::AggIntent;
use crate::ir::operator::arguments::{
    BinaryOpKind, GroupKeys, InfoMatcher, JoinKind, Reduction, RelationalSetOpKind, SampleKind,
    Source, TimeShift, VectorMatch, WindowFrame, WindowFrameUnits, WindowFuncKind,
};
use crate::ir::scalar::{Predicate, ProjectItem, ScalarExpr, SortKey};
use crate::ir::schema::aggregate_schema::aggregate_output_schema;
use crate::ir::schema::{ColumnId, DataType, Field, FieldDataType, Schema};
use crate::ir::SchemaDerivationError;
use crate::ir::{FreeVariableId, Slot};

/// All semantics owned by a binary operator.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BinaryOperator {
    /// Execute division only for finite operands, a nonzero divisor, and a
    /// normal finite result; otherwise use exact execution. Required by the
    /// relative-value division certificate, including floating-point range.
    #[serde(default)]
    pub checked_relative_division: bool,
    /// Conditional exact rewrites (such as temporal average from sum/count)
    /// require finite operands and quotient. Zero/subnormal results are valid;
    /// overflow must fall back to the original query rather than emit infinity.
    /// A NaN numerator over a finite nonzero divisor is NaN: a NaN sum comes
    /// from a NaN sample (or +Inf and -Inf), which makes the mean NaN.
    #[serde(default)]
    pub checked_finite_division: bool,
    pub kind: BinaryOpKind,
    /// `None` is the only currently supported vector/vector matching mode.
    /// The field is retained so execution never has to recover semantics by
    /// re-parsing PromQL.
    pub vector_match: Option<VectorMatch>,
}

/// Which samples a PromQL selector reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeRangeKind {
    /// An instant selector: `range` is the lookback horizon and the latest
    /// eligible sample per series is selected.
    Instant,
    /// A range selector (`m[5m]`): every sample in the window.
    Range,
}

/// The non-ASAP operator vocabulary. Children are [`Rc<OperatorNode>`], so an
/// ordinary operator can read a summary evaluation and a summary can read any
/// relational sub-DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// `#[serde(default)]` fields would otherwise make serde require `C: Default`.
#[serde(bound(deserialize = "C: Deserialize<'de>"))]
pub enum NonASAPOp<C = Rc<OperatorNode>> {
    /// Leaf. `schema` is the binding schema every positional `ColumnId` in
    /// the tree indexes into; `predicates` are leaf-level row filters (PromQL
    /// label matchers, pushed-down `WHERE` conjuncts).
    Scan {
        source: Source,
        #[serde(default)]
        predicates: Vec<Predicate<C>>,
        schema: Schema,
    },
    /// Leaf. The rows bound to free variable `id` at binding time: a relation of
    /// `schema`, every column non-null (the binder drops NULLs, so `host
    /// NOT IN $Y` is an anti-join with no NULL case). `host IN $Y` is
    /// `Join { Semi, host = Y.host, .., FreeVariableRelation(Y) }`.
    FreeVariableRelation { id: FreeVariableId, schema: Schema },
    /// SQL `VALUES` rows, or the one empty row of a `SELECT` without `FROM`.
    /// Row expressions have no input-column scope.
    Values {
        rows: Vec<Vec<ScalarExpr<C>>>,
        schema: Schema,
    },
    /// σ — row-level filter. Output schema = child schema.
    Filter { pred: Predicate<C>, child: C },
    /// π — projection.
    Project { cols: Vec<ProjectItem<C>>, child: C },
    /// γ + α — grouping + aggregate intents.
    Aggregate {
        reduction: Slot<Reduction>,
        measures: Vec<Slot<AggIntent>>,
        /// Output column names, exactly one entry per measure; an empty
        /// string means the default name (the intent's synthetic name).
        /// Required when deserialized: a missing list would not match the
        /// measures.
        output_names: Vec<String>,
        #[serde(default)]
        filters: Vec<Option<Predicate<C>>>,
        #[serde(default)]
        having: Option<Predicate<C>>,
        child: C,
    },
    Join {
        kind: JoinKind,
        pred: Predicate<C>,
        left: C,
        right: C,
    },
    SetOp {
        kind: RelationalSetOpKind,
        all: bool,
        left: C,
        right: C,
    },
    /// ⊕ — exact n-ary `UNION ALL` of union-compatible branches. The output
    /// schema is the first child's.
    Concat { children: Vec<C> },
    /// δ — deduplication; empty `cols` = all columns.
    Dedup { cols: Vec<ColumnId>, child: C },
    /// Order-by, per `partition_by` group when non-empty.
    Sort {
        keys: Vec<SortKey<C>>,
        #[serde(default)]
        partition_by: GroupKeys,
        child: C,
    },
    /// Row selection; `n = None` is offset-only. `partition_by` applies the
    /// limit per group (PromQL `topk by (..)`).
    Limit {
        n: Option<Slot<usize>>,
        offset: usize,
        #[serde(default)]
        partition_by: GroupKeys,
        child: C,
    },
    /// Arithmetic / comparison / set composition of two operands (PromQL
    /// binary operators). Mixed scalar/vector operations use Project or Filter.
    BinaryOp {
        operator: BinaryOperator,
        /// PromQL `bool` modifier: a comparison returns `0`/`1` instead of
        /// filtering. Valid only for comparison operators.
        #[serde(default)]
        return_bool: bool,
        lhs: C,
        rhs: C,
    },
    /// SQL analytic window function. Output schema = child schema + one
    /// column named `output_name`.
    SQLWindowFunc {
        func: WindowFuncKind,
        args: Vec<ScalarExpr<C>>,
        partition_by: GroupKeys,
        order_by: Vec<SortKey<C>>,
        #[serde(default)]
        frame: Option<WindowFrame>,
        output_name: String,
        child: C,
    },
    /// Temporal selection over a time-series input.
    TimeRange {
        range: Slot<Duration>,
        kind: TimeRangeKind,
        child: C,
    },
    /// PromQL `offset` / `@`: moves when `child` is evaluated.
    TimeShift { shift: TimeShift, child: C },
    /// The windows of `levels` (tumbling-window chains, widest first, each
    /// width a multiple of the next) that tile `(T - offset - range,
    /// T - offset]` at evaluation time `T`: the widest whole windows inside
    /// it, then, in each edge left over, the next level's whole windows, down
    /// to the narrowest level
    /// ([`cover_windows`](crate::ir::operator::tumbling_window_chain::cover_windows)).
    /// Output: the selected windows' rows, a time-indexed state with the
    /// levels' schema. Example: `range` 1 h over chains of 5 min and 15 s at
    /// `T` = 100 h + 105 s selects 11 windows of 5 min and 20 of 15 s; with
    /// `offset_ms` 1 h (PromQL `[1h] offset 1h`), the same windows an hour
    /// earlier.
    TimeRangeCover {
        range: Duration,
        /// How far before the evaluation time the range ends, in ms: a
        /// PromQL `offset` the cover reads under, a multiple of every level's
        /// width; 0 (default) without one.
        #[serde(default, skip_serializing_if = "is_zero")]
        offset_ms: u64,
        levels: Vec<C>,
    },
    /// PromQL `vector(s)`: a label-less instant vector carrying a scalar.
    PromqlVectorFromScalar(ScalarExpr<C>),
    /// ρ — PromQL `label_replace` / `label_join`.
    PromqlRelabel {
        dst: String,
        value: ScalarExpr<C>,
        child: C,
    },
    /// PromQL `info(v, selector)` label enrichment.
    PromqlInfoEnrich {
        #[serde(default)]
        selector: Vec<InfoMatcher>,
        child: C,
    },
    /// PromQL `limitk` / `limit_ratio`.
    PromqlSeriesSample {
        #[serde(default)]
        by: GroupKeys,
        kind: SampleKind,
        child: C,
    },
    /// PromQL subquery `<expr>[range:resolution]`.
    PromqlSubquery {
        range: Duration,
        #[serde(default)]
        resolution: Option<Duration>,
        child: C,
    },
}

impl<C> NonASAPOp<C> {
    /// The direct operator inputs, followed by the operator nodes referenced
    /// from this operator's scalar expressions.
    pub(crate) fn children(&self) -> Vec<&C> {
        let mut out = self.inputs();
        for expr in self.scalar_exprs() {
            out.extend(expr.operator_refs());
        }
        out
    }

    /// The direct operator inputs, in field order: a `Join`'s left then
    /// right. Their output columns, in this order, are the operator's
    /// [`input_scope`](NonASAPOp::input_scope).
    pub(crate) fn inputs(&self) -> Vec<&C> {
        use NonASAPOp::*;
        match self {
            Scan { .. }
            | Values { .. }
            | FreeVariableRelation { .. }
            | PromqlVectorFromScalar(_) => {
                vec![]
            }
            Filter { child, .. }
            | Project { child, .. }
            | Aggregate { child, .. }
            | Dedup { child, .. }
            | Sort { child, .. }
            | Limit { child, .. }
            | SQLWindowFunc { child, .. }
            | TimeRange { child, .. }
            | TimeShift { child, .. }
            | PromqlRelabel { child, .. }
            | PromqlInfoEnrich { child, .. }
            | PromqlSeriesSample { child, .. }
            | PromqlSubquery { child, .. } => vec![child],
            Join { left, right, .. } | SetOp { left, right, .. } => vec![left, right],
            BinaryOp { lhs, rhs, .. } => vec![lhs, rhs],
            Concat { children, .. } => children.iter().collect(),
            TimeRangeCover { levels, .. } => levels.iter().collect(),
        }
    }

    /// The operator's input scope: the output columns of its direct
    /// [`inputs`](NonASAPOp::inputs), in order, which its column references
    /// index. A `Join` of `[a, b]` and `[c]` reads `c` as `Column(2)`;
    /// [`map_input_columns`](NonASAPOp::map_input_columns) renumbers these
    /// references.
    pub(crate) fn input_scope(&self) -> Vec<&Field>
    where
        C: OperatorInput,
    {
        self.inputs()
            .into_iter()
            .flat_map(|input| input.schema().fields.iter())
            .collect()
    }

    /// Every scalar expression this operator owns.
    pub fn scalar_exprs(&self) -> Vec<&ScalarExpr<C>> {
        use NonASAPOp::*;
        match self {
            Scan { predicates, .. } => predicates.iter().map(|p| &p.0).collect(),
            Values { rows, .. } => rows.iter().flatten().collect(),
            Filter { pred, .. } | Join { pred, .. } => vec![&pred.0],
            Project { cols, .. } => cols.iter().map(|c| &c.expr).collect(),
            Aggregate {
                filters, having, ..
            } => filters
                .iter()
                .flatten()
                .chain(having.iter())
                .map(|p| &p.0)
                .collect(),
            Sort { keys, .. } => keys.iter().map(|k| &k.expr).collect(),
            SQLWindowFunc { args, order_by, .. } => args
                .iter()
                .chain(order_by.iter().map(|k| &k.expr))
                .collect(),
            PromqlVectorFromScalar(e) => vec![e],
            PromqlRelabel { value, .. } => vec![value],
            SetOp { .. }
            | Concat { .. }
            | Dedup { .. }
            | Limit { .. }
            | BinaryOp { .. }
            | FreeVariableRelation { .. }
            | TimeRange { .. }
            | TimeRangeCover { .. }
            | TimeShift { .. }
            | PromqlInfoEnrich { .. }
            | PromqlSeriesSample { .. }
            | PromqlSubquery { .. } => vec![],
        }
    }

    /// Rebuild this operator with `f` applied to every child, including the
    /// operator nodes referenced from scalar expressions, in the order
    /// [`map_parts`](NonASAPOp::map_parts) visits them. Every other field is
    /// cloned. `f` may change the reference type, e.g. from
    /// `Rc<OperatorNode>` to a node id.
    pub(crate) fn map_children<D>(&self, mut f: impl FnMut(&C) -> D) -> NonASAPOp<D> {
        self.map_parts(&mut |column| column, &mut f)
    }

    /// This operator with every column reference into its input scope
    /// renumbered by `column`: the columns of its direct inputs, in
    /// [`inputs`](NonASAPOp::inputs) order. A `Sort` by `Column(0)` over
    /// `[sum]` whose input becomes `[$promql_series_identity, sum]` must sort
    /// by `Column(1)`; the renumbering `0 → 1` gives that. Two references are
    /// in another scope and kept: a `Scan`'s predicates index its own
    /// schema, and an `Aggregate`'s `having` indexes its output. Operator
    /// nodes read from scalar expressions keep their own scope.
    pub(crate) fn map_input_columns(&self, column: &mut impl FnMut(ColumnId) -> ColumnId) -> Self
    where
        C: Clone,
    {
        self.map_parts(column, &mut C::clone)
    }

    /// One walk over every field of this operator: each column reference
    /// into its input scope renumbered by `column` (see
    /// [`map_input_columns`](NonASAPOp::map_input_columns)), each child and
    /// each operator node read from a scalar expression mapped by `f`, and
    /// every other field cloned. A `Scan`'s predicates, an `Aggregate`'s
    /// `having` and the expressions of an operator without inputs index
    /// another scope, so their columns are kept.
    ///
    /// `f` runs in [`Self::children`] order (direct inputs first), so a
    /// caller may hand out replacements by position. Example:
    /// `Project { child: q, cols: [q.value + scalar(c)] }` calls `f` on `q`,
    /// then on `c`.
    fn map_parts<D>(
        &self,
        column: &mut impl FnMut(ColumnId) -> ColumnId,
        f: &mut impl FnMut(&C) -> D,
    ) -> NonASAPOp<D> {
        use NonASAPOp::*;
        fn kept(column: ColumnId) -> ColumnId {
            column
        }
        fn map_pred<C, D>(
            p: &Predicate<C>,
            column: &mut impl FnMut(ColumnId) -> ColumnId,
            f: &mut impl FnMut(&C) -> D,
        ) -> Predicate<D> {
            Predicate(p.0.map_parts(column, f))
        }
        fn map_keys<C, D>(
            keys: &[SortKey<C>],
            column: &mut impl FnMut(ColumnId) -> ColumnId,
            f: &mut impl FnMut(&C) -> D,
        ) -> Vec<SortKey<D>> {
            keys.iter()
                .map(|k| SortKey {
                    expr: k.expr.map_parts(column, f),
                    ascending: k.ascending,
                    nulls_first: k.nulls_first,
                })
                .collect()
        }
        match self {
            Scan {
                source,
                predicates,
                schema,
            } => Scan {
                source: source.clone(),
                predicates: predicates
                    .iter()
                    .map(|p| map_pred(p, &mut kept, f))
                    .collect(),
                schema: schema.clone(),
            },
            Values { rows, schema } => Values {
                rows: rows
                    .iter()
                    .map(|row| row.iter().map(|e| e.map_parts(&mut kept, f)).collect())
                    .collect(),
                schema: schema.clone(),
            },
            FreeVariableRelation { id, schema } => FreeVariableRelation {
                id: id.clone(),
                schema: schema.clone(),
            },
            PromqlVectorFromScalar(e) => PromqlVectorFromScalar(e.map_parts(&mut kept, f)),
            Filter { pred, child } => {
                let child = f(child);
                Filter {
                    pred: map_pred(pred, column, f),
                    child,
                }
            }
            Project { cols, child } => {
                let child = f(child);
                let cols = cols
                    .iter()
                    .map(|c| ProjectItem {
                        alias: c.alias.clone(),
                        expr: c.expr.map_parts(column, f),
                    })
                    .collect();
                Project { cols, child }
            }
            Aggregate {
                reduction,
                measures,
                output_names,
                filters,
                having,
                child,
            } => {
                let child = f(child);
                let filters = filters
                    .iter()
                    .map(|p| p.as_ref().map(|p| map_pred(p, column, f)))
                    .collect();
                let having = having.as_ref().map(|p| map_pred(p, &mut kept, f));
                Aggregate {
                    reduction: reduction.map(|r| r.map_columns(column)),
                    measures: measures
                        .iter()
                        .map(|m| m.map(|m| m.map_columns(column)))
                        .collect(),
                    output_names: output_names.clone(),
                    filters,
                    having,
                    child,
                }
            }
            Join {
                kind,
                pred,
                left,
                right,
            } => {
                let (left, right) = (f(left), f(right));
                Join {
                    kind: kind.clone(),
                    pred: map_pred(pred, column, f),
                    left,
                    right,
                }
            }
            SetOp {
                kind,
                all,
                left,
                right,
            } => SetOp {
                kind: kind.clone(),
                all: *all,
                left: f(left),
                right: f(right),
            },
            Concat { children } => Concat {
                children: children.iter().map(f).collect(),
            },
            Dedup { cols, child } => Dedup {
                cols: cols.iter().map(|&c| column(c)).collect(),
                child: f(child),
            },
            Sort {
                keys,
                partition_by,
                child,
            } => {
                let child = f(child);
                Sort {
                    keys: map_keys(keys, column, f),
                    partition_by: partition_by.map_columns(column),
                    child,
                }
            }
            Limit {
                n,
                offset,
                partition_by,
                child,
            } => Limit {
                n: n.clone(),
                offset: *offset,
                partition_by: partition_by.map_columns(column),
                child: f(child),
            },
            BinaryOp {
                operator,
                return_bool,
                lhs,
                rhs,
            } => BinaryOp {
                operator: operator.clone(),
                return_bool: *return_bool,
                lhs: f(lhs),
                rhs: f(rhs),
            },
            SQLWindowFunc {
                func,
                args,
                partition_by,
                order_by,
                frame,
                output_name,
                child,
            } => {
                let child = f(child);
                let args = args.iter().map(|e| e.map_parts(column, f)).collect();
                let order_by = map_keys(order_by, column, f);
                SQLWindowFunc {
                    func: func.clone(),
                    args,
                    partition_by: partition_by.map_columns(column),
                    order_by,
                    frame: frame.clone(),
                    output_name: output_name.clone(),
                    child,
                }
            }
            TimeRange { range, kind, child } => TimeRange {
                range: range.clone(),
                kind: *kind,
                child: f(child),
            },
            TimeShift { shift, child } => TimeShift {
                shift: *shift,
                child: f(child),
            },
            TimeRangeCover {
                range,
                offset_ms,
                levels,
            } => TimeRangeCover {
                range: *range,
                offset_ms: *offset_ms,
                levels: levels.iter().map(&mut *f).collect(),
            },
            PromqlRelabel { dst, value, child } => {
                let child = f(child);
                PromqlRelabel {
                    dst: dst.clone(),
                    value: value.map_parts(column, f),
                    child,
                }
            }
            PromqlInfoEnrich { selector, child } => PromqlInfoEnrich {
                selector: selector.clone(),
                child: f(child),
            },
            PromqlSeriesSample { by, kind, child } => PromqlSeriesSample {
                by: by.map_columns(column),
                kind: *kind,
                child: f(child),
            },
            PromqlSubquery {
                range,
                resolution,
                child,
            } => PromqlSubquery {
                range: *range,
                resolution: *resolution,
                child: f(child),
            },
        }
    }

    /// The variant name, for diagnostics and export.
    pub(crate) fn kind_name(&self) -> &'static str {
        use NonASAPOp::*;
        match self {
            Scan { .. } => "Scan",
            FreeVariableRelation { .. } => "FreeVariableRelation",
            Values { .. } => "Values",
            Filter { .. } => "Filter",
            Project { .. } => "Project",
            Aggregate { .. } => "Aggregate",
            Join { .. } => "Join",
            SetOp { .. } => "SetOp",
            Concat { .. } => "Concat",
            Dedup { .. } => "Dedup",
            Sort { .. } => "Sort",
            Limit { .. } => "Limit",
            BinaryOp { .. } => "BinaryOp",
            SQLWindowFunc { .. } => "SQLWindowFunc",
            TimeRange { .. } => "TimeRange",
            TimeRangeCover { .. } => "TimeRangeCover",
            TimeShift { .. } => "TimeShift",
            PromqlVectorFromScalar(_) => "PromqlVectorFromScalar",
            PromqlRelabel { .. } => "PromqlRelabel",
            PromqlInfoEnrich { .. } => "PromqlInfoEnrich",
            PromqlSeriesSample { .. } => "PromqlSeriesSample",
            PromqlSubquery { .. } => "PromqlSubquery",
        }
    }
}

impl<I: OperatorInput> NonASAPOp<I> {
    /// Whether two structurally equal copies of this node may be one shared
    /// node: every execution over the same input rows returns the same
    /// output rows, so one copy over their one input can be computed (or
    /// stored) once and read by both readers.
    ///
    /// Ties are the one place the input order decides: a `Sort` keeps tied
    /// rows in input order (a stable sort), and an exact top-k ranks with that
    /// sort. That tie order counts as fixed. An operator that picks rows by
    /// input order alone does not return the same rows:
    /// - a `Limit` or `OFFSET` whose child is not a `Sort` with the same
    ///   partitions (`LIMIT 10` may return any 10 rows);
    /// - a `Dedup` on some but not all columns (which row of each key
    ///   survives is unspecified);
    /// - a window function that reads row positions (`ROW_NUMBER`, `LAG`,
    ///   `FIRST_VALUE`, a `ROWS` frame, …) without an `ORDER BY`.
    ///
    /// Every other operator computes its output from the input rows' values
    /// only. `limitk` and `limit_ratio` pick the same series on every
    /// evaluation by definition ([`SampleKind`]). This assumes every scalar
    /// function the IR accepts is deterministic (no `random()`; unregistered
    /// SQL functions are rejected) and that a deployment's
    /// `AggIntent::Extension` returns the same rows for the same input.
    pub(crate) fn is_shareable_when_equal(&self) -> bool {
        use NonASAPOp::*;
        match self {
            Limit {
                n,
                offset,
                partition_by,
                child,
            } => {
                (n.is_none() && *offset == 0)
                    || matches!(child.operator(), Operator::NonASAP(Sort { partition_by: sorted_by, .. })
                        if sorted_by == *partition_by)
            }
            // Empty `cols` means every column.
            Dedup { cols, child } => {
                cols.is_empty()
                    || cols.iter().collect::<std::collections::BTreeSet<_>>().len()
                        == child.schema().fields.len()
            }
            SQLWindowFunc {
                func,
                order_by,
                frame,
                ..
            } => {
                let reads_row_positions = match func {
                    WindowFuncKind::RowNumber
                    | WindowFuncKind::Lag
                    | WindowFuncKind::Lead
                    | WindowFuncKind::LagInFrame
                    | WindowFuncKind::LeadInFrame
                    | WindowFuncKind::FirstValue
                    | WindowFuncKind::LastValue
                    | WindowFuncKind::NthValue(_) => true,
                    WindowFuncKind::Rank | WindowFuncKind::DenseRank => false,
                    WindowFuncKind::Sum
                    | WindowFuncKind::Avg
                    | WindowFuncKind::Count
                    | WindowFuncKind::Min
                    | WindowFuncKind::Max => frame
                        .as_ref()
                        .is_some_and(|frame| frame.units == WindowFrameUnits::Rows),
                };
                !reads_row_positions || !order_by.is_empty()
            }
            Scan { .. }
            | Values { .. }
            | FreeVariableRelation { .. }
            | Filter { .. }
            | Project { .. }
            | Aggregate { .. }
            | Join { .. }
            | SetOp { .. }
            | Concat { .. }
            | Sort { .. }
            | BinaryOp { .. }
            | TimeRange { .. }
            | TimeShift { .. }
            | TimeRangeCover { .. }
            | PromqlVectorFromScalar(_)
            | PromqlRelabel { .. }
            | PromqlInfoEnrich { .. }
            | PromqlSeriesSample { .. }
            | PromqlSubquery { .. } => true,
        }
    }

    /// Output schema derived from this operator's parameters and its
    /// children's (already derived) schemas.
    pub(crate) fn output_schema(&self) -> Result<Schema, SchemaDerivationError> {
        use NonASAPOp::*;
        Ok(match self {
            Scan { schema, .. } | Values { schema, .. } | FreeVariableRelation { schema, .. } => {
                schema.clone()
            }

            Aggregate {
                reduction,
                measures,
                output_names,
                child,
                filters,
                ..
            } => {
                let schema_free_variable = |free_variable: &FreeVariableId| {
                    SchemaDerivationError::SchemaDependsOnFreeVariable(free_variable.0.clone())
                };
                let reduction = match reduction {
                    Slot::Value(reduction) => reduction,
                    Slot::FreeVariable(free_variable) => {
                        return Err(schema_free_variable(free_variable))
                    }
                };
                let measures = measure_values(measures).map_err(schema_free_variable)?;
                if let [AggIntent::TopK { k, .. }] = measures.as_slice() {
                    let name = crate::ir::schema::topk::topk_output_name(k, output_names);
                    let cols =
                        crate::ir::schema::topk::ranked_row_projection(child, reduction, &name)?;
                    let mut output = NonASAPOp::Project {
                        cols,
                        child: child.clone(),
                    }
                    .output_schema()?;
                    output.unique_keys = crate::ir::schema::topk::exact_topk_unique_keys(
                        child,
                        reduction.group_keys().map_or(0, |keys| keys.len()),
                        &output,
                    );
                    return Ok(output);
                }
                let mut output =
                    aggregate_output_schema(child.schema(), reduction, &measures, output_names)?;
                let offset = reduction.group_keys().map_or(0, |keys| keys.len());
                // A filtered quantile is NULL for a group without a matching
                // row, as its summary estimate is.
                for (index, measure) in measures.iter().enumerate() {
                    if matches!(measure, AggIntent::Quantile { .. })
                        && filters.get(index).is_some_and(Option::is_some)
                    {
                        if let Some(field) = output.fields.get_mut(offset + index) {
                            field.nullable = true;
                        }
                    }
                }
                // Over a relation, a quantile is also NULL for a global
                // aggregate of no row and a group whose values are all NULL.
                if child.result_kind() == OperatorResultKind::Relation {
                    for (index, measure) in measures.iter().enumerate() {
                        if matches!(measure, AggIntent::Quantile { .. })
                            && (offset == 0
                                || measure
                                    .input_cols()
                                    .iter()
                                    .any(|i| child.schema().fields[*i].nullable))
                        {
                            if let Some(field) = output.fields.get_mut(offset + index) {
                                field.nullable = true;
                            }
                        }
                    }
                }
                if child.result_kind() == OperatorResultKind::Relation {
                    for (index, measure) in measures.iter().enumerate() {
                        // SQL's sample `STDDEV`/`VAR_SAMP` is NULL for a group
                        // of fewer than two values; the others, and the
                        // population forms, for a group of no value.
                        let sample = matches!(
                            measure,
                            AggIntent::StdDev {
                                population: false,
                                ..
                            } | AggIntent::Variance {
                                population: false,
                                ..
                            }
                        );
                        if matches!(
                            measure,
                            AggIntent::Sum { .. }
                                | AggIntent::Avg { .. }
                                | AggIntent::Min { .. }
                                | AggIntent::Max { .. }
                                | AggIntent::StdDev { .. }
                                | AggIntent::Variance { .. }
                        ) {
                            let nullable = sample
                                || offset == 0
                                || filters.get(index).is_some_and(Option::is_some)
                                || measure
                                    .input_cols()
                                    .iter()
                                    .any(|i| child.schema().fields[*i].nullable);
                            if let Some(field) = output.fields.get_mut(offset + index) {
                                field.nullable = nullable;
                            }
                        }
                    }
                }
                output
            }

            Filter { child, .. }
            | Sort { child, .. }
            | Limit { child, .. }
            | PromqlSubquery { child, .. }
            | PromqlSeriesSample { child, .. }
            | PromqlInfoEnrich { child, .. }
            | TimeRange { child, .. }
            | TimeShift { child, .. } => child.schema().clone(),
            // The levels' rows, which share one schema (`validate_inputs`).
            TimeRangeCover { levels, .. } => {
                self.validate_inputs()?;
                levels[0].schema().clone()
            }

            // ρ — relabel preserves every input column and writes one label
            // `dst` (Utf8): overwritten in place if it already exists, else
            // appended (nullable). Row-uniqueness is no longer provable.
            PromqlRelabel { dst, child, .. } => {
                let mut out = child.schema().clone();
                if let Some(existing) = out.fields.iter_mut().find(|c| c.name == *dst) {
                    existing.dtype = FieldDataType::Plain(DataType::Utf8);
                    existing.nullable = true;
                } else {
                    out.fields
                        .push(Field::plain(dst.clone(), DataType::Utf8, true));
                }
                out.unique_keys.clear();
                out
            }

            // π — one output column per projection item. A bare column item
            // keeps its field verbatim, so an `ExactAggregate` state column
            // can pass through a projection unchanged; any other expression
            // is typed against the input and must read plain values.
            Project { cols, child } => {
                let in_schema = child.schema();
                let fields: Vec<Field> = cols
                    .iter()
                    .enumerate()
                    .map(|(i, item)| {
                        let mut field = match &item.expr {
                            ScalarExpr::Column(id) if in_schema.fields.get(*id).is_some() => {
                                in_schema.fields[*id].clone()
                            }
                            expr => {
                                let (dtype, nullable) = expr.scalar_type(in_schema)?;
                                Field::plain(String::new(), dtype, nullable)
                            }
                        };
                        field.name = item
                            .alias
                            .clone()
                            .unwrap_or_else(|| default_proj_name(&item.expr, i, in_schema));
                        Ok(field)
                    })
                    .collect::<Result<Vec<_>, SchemaDerivationError>>()?;
                let time_index = fields.iter().position(|c| c.name == "ts");
                let unique_keys = in_schema
                    .unique_keys
                    .iter()
                    .filter_map(|key| {
                        key.iter()
                            .map(|input_col| {
                                cols.iter().position(|item| {
                                    matches!(&item.expr, ScalarExpr::Column(col) if col == input_col)
                                })
                            })
                            .collect::<Option<Vec<_>>>()
                    })
                    .collect();
                Schema {
                    fields,
                    time_index,
                    unique_keys,
                    closed: true,
                }
            }

            Dedup { cols, child } => {
                let mut out = child.schema().clone();
                if !cols.is_empty() {
                    out.add_unique_key(cols.clone());
                }
                out
            }

            Concat { children } => {
                let mut s = children
                    .first()
                    .ok_or(SchemaDerivationError::EmptyConcat)?
                    .schema()
                    .clone();
                // A column is nullable if any child's is: a rolled-up
                // grouping key is NULL only in the coarser levels.
                for child in &children[1..] {
                    for (field, other) in s.fields.iter_mut().zip(&child.schema().fields) {
                        field.nullable |= other.nullable;
                    }
                }
                s.unique_keys.clear();
                s
            }
            SetOp { left, .. } => {
                let mut s = left.schema().clone();
                s.unique_keys.clear();
                s
            }
            Join {
                kind,
                pred,
                left,
                right,
            } => {
                let l = left.schema();
                let r = right.schema();
                if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                    // A semi- or anti-join with a free variable relation keeps some of
                    // `left`'s rows as they are (whole states selected by
                    // their keys, or an `Aggregate`'s rows over a `HAVING`
                    // threshold free variable), so `left`'s keys stay unique. Other
                    // semi-joins keep no keys: only the free variables' lowering
                    // reads them, and keeping them would change plans of
                    // unrelated SQL.
                    let unique_keys = if right.operator().is_free_variable_relation() {
                        l.unique_keys.clone()
                    } else {
                        Vec::new()
                    };
                    return Ok(Schema {
                        unique_keys,
                        ..l.clone()
                    });
                }
                let (left_null, right_null) = match kind {
                    JoinKind::Left => (false, true),
                    JoinKind::Right => (true, false),
                    JoinKind::Full => (true, true),
                    JoinKind::Inner | JoinKind::Cross => (false, false),
                    JoinKind::Semi | JoinKind::Anti => unreachable!("handled above"),
                };
                let l_len = l.fields.len();
                let mut fields = Vec::with_capacity(l_len + r.fields.len());
                fields.extend(l.fields.iter().cloned().map(|mut c| {
                    c.nullable |= left_null;
                    c
                }));
                fields.extend(r.fields.iter().cloned().map(|mut c| {
                    c.nullable |= right_null;
                    c
                }));
                let time_index = l.time_index.or(r.time_index.map(|i| i + l_len));
                Schema {
                    fields,
                    time_index,
                    unique_keys: if *kind == JoinKind::Inner {
                        inner_join_unique_keys(&pred.0, l, r)
                    } else {
                        Vec::new()
                    },
                    closed: l.closed && r.closed,
                }
            }
            SQLWindowFunc {
                func,
                args,
                output_name,
                child,
                ..
            } => {
                let mut out = child.schema().clone();
                let arg = args.first().map(|a| a.scalar_type(&out)).transpose()?;
                let arg_dtype = || {
                    arg.as_ref()
                        .map(|(ty, _)| ty.clone())
                        .unwrap_or(DataType::Null)
                };
                let (dtype, nullable) = match func {
                    WindowFuncKind::RowNumber
                    | WindowFuncKind::Rank
                    | WindowFuncKind::DenseRank
                    | WindowFuncKind::Count => (DataType::Int64, false),
                    WindowFuncKind::Sum => (arg_dtype(), true),
                    WindowFuncKind::Avg => (DataType::Float64, true),
                    WindowFuncKind::Lag
                    | WindowFuncKind::Lead
                    | WindowFuncKind::LagInFrame
                    | WindowFuncKind::LeadInFrame
                    | WindowFuncKind::FirstValue
                    | WindowFuncKind::LastValue
                    | WindowFuncKind::NthValue(_) => (arg_dtype(), true),
                    WindowFuncKind::Min | WindowFuncKind::Max => (arg_dtype(), true),
                };
                out.fields
                    .push(Field::plain(output_name.clone(), dtype, nullable));
                out
            }

            // `vector(s)` yields a label-less instant vector: the (ts, value)
            // floor and nothing else; its full label set (empty) is known.
            PromqlVectorFromScalar(_) => Schema {
                fields: vec![
                    Field::plain("ts", DataType::Timestamp, false),
                    Field::plain("value", DataType::Float64, false),
                ],
                time_index: Some(0),
                unique_keys: Vec::new(),
                closed: true,
            },

            // The output shape of `<vector> op <scalar>` is the vector side's:
            // a scalar operand contributes only its value, no labels. A `bool`
            // comparison still produces the vector's shape (values 0/1).
            BinaryOp {
                lhs, rhs, operator, ..
            } => {
                let mut output = lhs.schema().clone();
                let grouping = operator
                    .vector_match
                    .as_ref()
                    .and_then(|m| m.grouping.as_ref());
                let right_rows = matches!(
                    operator.kind,
                    BinaryOpKind::Set(crate::ir::operator::PromQLVectorSetOpKind::Or)
                ) || matches!(grouping, Some(g) if g.side == crate::ir::operator::GroupSide::Right);
                let mut additions = Vec::new();
                if right_rows {
                    additions.extend(
                        rhs.schema()
                            .fields
                            .iter()
                            .filter(|c| c.plain_dtype() == Some(&DataType::Utf8))
                            .cloned(),
                    );
                }
                if let Some(grouping) = grouping {
                    additions.extend(
                        grouping
                            .labels
                            .iter()
                            .map(|name| Field::plain(name.clone(), DataType::Utf8, true)),
                    );
                }
                for column in additions {
                    if !output.fields.iter().any(|c| c.name == column.name) {
                        output.fields.push(column);
                    }
                }
                output
            }
        })
    }

    /// The output category derived from this operator and its children.
    pub(crate) fn output_kind(&self) -> OperatorResultKind {
        use NonASAPOp::*;
        match self {
            Scan { source, .. } => match source {
                Source::TimeSeries { .. } => OperatorResultKind::InstantVector,
                Source::Table { .. } => OperatorResultKind::Relation,
            },
            Values { .. }
            | FreeVariableRelation { .. } | SQLWindowFunc { .. } => OperatorResultKind::Relation,
            // The windows it selects from time-indexed states.
            TimeRangeCover { .. } => OperatorResultKind::State,
            TimeRange { child, .. } if child.result_kind() == OperatorResultKind::Relation => {
                OperatorResultKind::Relation
            }
            // Over a time-indexed state (a chain): the windows it selects.
            TimeRange { child, .. } | TimeShift { child, .. }
                if child.result_kind() == OperatorResultKind::State =>
            {
                OperatorResultKind::State
            }
            TimeRange { kind, .. } => match kind {
                TimeRangeKind::Instant => OperatorResultKind::InstantVector,
                TimeRangeKind::Range => OperatorResultKind::RangeVector,
            },
            PromqlSubquery { .. } => OperatorResultKind::RangeVector,
            PromqlVectorFromScalar(_) => OperatorResultKind::InstantVector,
            // A per-entity range reduction turns a range vector into an
            // instant vector; a cross-series reduction keeps its input's
            // category (a SQL GROUP BY stays a relation).
            Aggregate {
                reduction, child, ..
            } => match (reduction.value(), child.result_kind()) {
                (Some(Reduction::PerEntity), OperatorResultKind::RangeVector)
                | (_, OperatorResultKind::State) => OperatorResultKind::InstantVector,
                (_, kind) => kind,
            },
            Project { child, cols, .. } if cols.iter().any(|item| matches!(item.expr, ScalarExpr::Column(i) if child.schema().fields.get(i).is_some_and(|f| !f.is_plain()))) => OperatorResultKind::State,
            // Selecting whole states by their plain (key) columns keeps them states.
            Filter { child, pred } if selects_states(child, pred) => OperatorResultKind::State,
            Filter { child, .. }
            | Project { child, .. }
            | Dedup { child, .. }
            | Sort { child, .. }
            | Limit { child, .. }
            | TimeShift { child, .. }
            | PromqlRelabel { child, .. }
            | PromqlInfoEnrich { child, .. }
            | PromqlSeriesSample { child, .. } => readable(child.result_kind()),
            // Selecting whole states by their key columns keeps them states:
            // the key selection of a summary state by a free variable's bound rows.
            Join {
                kind,
                left,
                right,
                pred,
            } if selects_states_by_join(kind, left, right, pred) => OperatorResultKind::State,
            Join { left, .. } | SetOp { left, .. } => readable(left.result_kind()),
            Concat { children, .. } => children
                .first()
                .map_or(OperatorResultKind::Relation, |c| readable(c.result_kind())),
            BinaryOp { lhs, .. } => readable(lhs.result_kind()),
        }
    }

    /// Local producer/consumer contract checks that need only this operator
    /// and its children's output categories.
    pub(crate) fn validate_inputs(&self) -> Result<(), SchemaDerivationError> {
        use NonASAPOp::*;
        let no_state = |node: &I, what: &str| {
            if node.result_kind() == OperatorResultKind::State {
                Err(SchemaDerivationError::InvalidScalarSignature(format!(
                    "{what} consumes summary state; read it out first"
                )))
            } else {
                Ok(())
            }
        };
        let invalid = |message: &str| SchemaDerivationError::InvalidScalarSignature(message.into());
        let predicate =
            |pred: &Predicate<I>, scope: &Schema| -> Result<(), SchemaDerivationError> {
                if matches!(
                    pred.0.scalar_type(scope)?.0,
                    DataType::Bool | DataType::Null
                ) {
                    Ok(())
                } else {
                    Err(invalid("predicate must be boolean"))
                }
            };
        let instant = |child: &I| -> Result<(), SchemaDerivationError> {
            if child.result_kind() == OperatorResultKind::InstantVector {
                Ok(())
            } else {
                Err(invalid("operation requires an instant vector"))
            }
        };
        let columns = |cols: &[usize], scope: &Schema| -> Result<(), SchemaDerivationError> {
            if cols.iter().any(|i| *i >= scope.fields.len()) {
                Err(invalid("column outside operator input scope"))
            } else {
                Ok(())
            }
        };
        match self {
            Scan {
                predicates, schema, ..
            } => {
                for pred in predicates {
                    predicate(pred, schema)?;
                }
            }
            FreeVariableRelation { schema, .. } => {
                if schema.fields.iter().any(|field| field.nullable) {
                    return Err(invalid("a free variable relation's columns are not null"));
                }
            }
            Values { rows, schema } => {
                for row in rows {
                    if row.len() != schema.fields.len() {
                        return Err(invalid("Values row width differs from its schema"));
                    }
                    for (expr, field) in row.iter().zip(&schema.fields) {
                        let (ty, nullable) = expr.scalar_type(&Schema::default())?;
                        if field
                            .plain_dtype()
                            .is_none_or(|declared| *declared != ty && ty != DataType::Null)
                            || nullable && !field.nullable
                        {
                            return Err(invalid(
                                "Values expression differs from declared type/nullability",
                            ));
                        }
                    }
                }
            }
            Filter { child, pred } => {
                if !selects_states(child, pred) {
                    no_state(child, "Filter")?;
                }
                predicate(pred, child.schema())?;
            }
            Project { child, cols, .. } => {
                for col in cols {
                    if let ScalarExpr::Column(index) = col.expr {
                        columns(&[index], child.schema())?;
                    } else {
                        col.expr.scalar_type(child.schema())?;
                    }
                }
            }
            BinaryOp {
                lhs,
                rhs,
                operator,
                return_bool,
            } => {
                no_state(lhs, "BinaryOp")?;
                no_state(rhs, "BinaryOp")?;
                if lhs.result_kind() != rhs.result_kind()
                    || lhs.result_kind() == OperatorResultKind::RangeVector
                {
                    return Err(invalid("binary operands have incompatible result kinds"));
                }
                if *return_bool && !matches!(operator.kind, BinaryOpKind::Compare(_)) {
                    return Err(invalid("bool mode requires a comparison"));
                }
            }
            Join {
                kind,
                left,
                right,
                pred,
            } => {
                if !selects_states_by_join(kind, left, right, pred) {
                    no_state(left, "Join")?;
                }
                no_state(right, "Join")?;
                // A semi- or anti-join with a free variable relation keeps the left
                // input's rows (or series, of a PromQL vector, or states)
                // whose key the free variable holds: its left may be any rows.
                let selects_by_free_variable = self
                    .free_variable_join_where(|right| right.operator().is_free_variable_relation())
                    .is_some();
                if !selects_by_free_variable && left.result_kind() != OperatorResultKind::Relation
                    || right.result_kind() != OperatorResultKind::Relation
                {
                    return Err(invalid("SQL join requires relations"));
                }
                let scope = Schema::new(self.input_scope().into_iter().cloned().collect());
                predicate(pred, &scope)?;
            }
            SetOp { left, right, .. } => {
                no_state(left, "SetOp")?;
                no_state(right, "SetOp")?;
                if left.result_kind() != OperatorResultKind::Relation
                    || right.result_kind() != OperatorResultKind::Relation
                {
                    return Err(invalid("SQL set operation requires relations"));
                }
            }
            Concat { children, .. } => {
                for child in children {
                    no_state(child, "Concat")?;
                }
            }
            TimeRangeCover { range, levels, .. } => {
                let range_ms = u64::try_from(range.as_millis()).unwrap_or(u64::MAX);
                let widths: Vec<u64> = levels
                    .iter()
                    .map(|level| {
                        level
                            .operator()
                            .chain_tumbling_window_width_ms()
                            .ok_or_else(|| {
                                invalid("a time-range cover reads tumbling-window chains")
                            })
                    })
                    .collect::<Result<_, _>>()?;
                if widths.len() < 2 {
                    return Err(invalid(
                        "a time-range cover reads at least two chain levels",
                    ));
                }
                for pair in widths.windows(2) {
                    if pair[1] == 0 || pair[0] <= pair[1] || !pair[0].is_multiple_of(pair[1]) {
                        return Err(invalid(
                            "a time-range cover's levels are widest first, each a multiple of the next",
                        ));
                    }
                }
                if !range_ms.is_multiple_of(widths[widths.len() - 1]) {
                    return Err(invalid(
                        "a time-range cover's range is whole windows of its narrowest level",
                    ));
                }
                if levels
                    .iter()
                    .any(|level| level.schema() != levels[0].schema())
                {
                    return Err(invalid(
                        "a time-range cover's levels have different schemas",
                    ));
                }
            }
            Aggregate {
                child,
                filters,
                measures,
                output_names,
                having,
                reduction,
            } => {
                no_state(child, "Aggregate")?;
                // One name per measure; an empty name keeps the default.
                if output_names.len() != measures.len() {
                    return Err(SchemaDerivationError::InvalidScalarSignature(format!(
                        "aggregate output names differ from measures: {} output names for {} measures",
                        output_names.len(),
                        measures.len()
                    )));
                }
                if let Slot::Value(Reduction::Reduce(keys)) = reduction {
                    columns(keys.keys(), child.schema())?;
                }
                for measure in measures.iter().filter_map(Slot::value) {
                    columns(&measure.input_cols(), child.schema())?;
                }
                if !filters.is_empty() && filters.len() != measures.len() {
                    return Err(invalid("aggregate filter count differs from measure count"));
                }
                for pred in filters.iter().flatten() {
                    predicate(pred, child.schema())?;
                }
                if let Some(pred) = having {
                    predicate(pred, &self.output_schema()?)?;
                }
            }
            Dedup { child, cols } => {
                no_state(child, "Dedup")?;
                columns(cols, child.schema())?;
            }
            Sort {
                child,
                keys,
                partition_by,
            } => {
                columns(partition_by.keys(), child.schema())?;
                for key in keys {
                    key.expr.scalar_type(child.schema())?;
                }
            }
            Limit {
                child,
                partition_by,
                ..
            } => columns(partition_by.keys(), child.schema())?,
            SQLWindowFunc {
                child,
                args,
                order_by,
                partition_by,
                ..
            } => {
                if child.result_kind() != OperatorResultKind::Relation {
                    return Err(invalid("SQL window requires a relation"));
                }
                columns(partition_by.keys(), child.schema())?;
                for expr in args.iter().chain(order_by.iter().map(|k| &k.expr)) {
                    expr.scalar_type(child.schema())?;
                }
            }
            PromqlVectorFromScalar(expr) => {
                if expr.scalar_type(&Schema::default())? != (DataType::Float64, false) {
                    return Err(invalid("vector() requires a non-null float scalar"));
                }
            }
            PromqlSubquery { child, .. }
            | PromqlInfoEnrich { child, .. }
            | PromqlSeriesSample { child, .. } => instant(child)?,
            PromqlRelabel { child, value, .. } => {
                instant(child)?;
                if value.scalar_type(child.schema())?.0 != DataType::Utf8 {
                    return Err(invalid("label expression requires a string"));
                }
            }
            TimeRange { child, .. } | TimeShift { child, .. }
                if child.result_kind() == OperatorResultKind::State =>
            {
                if !is_time_indexed_state(child) {
                    return Err(invalid(
                        "a time selection over state requires a time-indexed state",
                    ));
                }
                if matches!(
                    self,
                    TimeRange {
                        kind: TimeRangeKind::Instant,
                        ..
                    }
                ) {
                    return Err(invalid("a time selection over a chain is a range"));
                }
            }
            TimeRange { child, .. } => {
                if child.result_kind() != OperatorResultKind::Relation {
                    instant(child)?;
                }
            }
            TimeShift { child, .. } => {
                // A relation is a SQL table's rows, shifted under a trailing
                // window's tumbling window.
                if !matches!(
                    child.result_kind(),
                    OperatorResultKind::InstantVector
                        | OperatorResultKind::RangeVector
                        | OperatorResultKind::Relation
                ) {
                    return Err(invalid("time shift requires a vector or a relation"));
                }
            }
        }
        Ok(())
    }
}

/// A evaluation-shaped category for a value-level operator over `kind`: state
/// never flows through an ordinary operator unchanged in category.
/// Each input retains its keys only when the equality predicates constrain
/// the other input to at most one matching row. In particular this preserves
/// grouped sum/count keys through the SQL-average implementation.
fn inner_join_unique_keys<I>(
    predicate: &ScalarExpr<I>,
    left: &Schema,
    right: &Schema,
) -> Vec<Vec<ColumnId>> {
    use crate::ir::scalar::CompareOpKind;
    fn columns<I>(expr: &ScalarExpr<I>) -> Option<(ColumnId, ColumnId)> {
        if let ScalarExpr::Compare {
            left,
            op: CompareOpKind::Eq,
            right,
            ..
        } = expr
        {
            if let (ScalarExpr::Column(a), ScalarExpr::Column(b)) = (left.as_ref(), right.as_ref())
            {
                return Some((*a, *b));
            }
        }
        None
    }
    fn equality<I>(expr: &ScalarExpr<I>) -> Option<(ColumnId, ColumnId)> {
        if let Some(pair) = columns(expr) {
            return Some(pair);
        }
        // Grouped nullable keys use `a=b OR (a IS NULL AND b IS NULL)`.
        if let ScalarExpr::BoolOr(terms) = expr {
            if terms.len() == 2 {
                for (equal, nulls) in [(&terms[0], &terms[1]), (&terms[1], &terms[0])] {
                    let Some((a, b)) = columns(equal) else {
                        continue;
                    };
                    if let ScalarExpr::BoolAnd(nulls) = nulls {
                        let null_columns: Option<Vec<_>> = nulls
                            .iter()
                            .map(|term| match term {
                                ScalarExpr::IsNull(column) => match column.as_ref() {
                                    ScalarExpr::Column(column) => Some(*column),
                                    _ => None,
                                },
                                _ => None,
                            })
                            .collect();
                        if let Some(columns) = null_columns {
                            if columns.len() == 2 && columns.contains(&a) && columns.contains(&b) {
                                return Some((a, b));
                            }
                        }
                    }
                }
            }
        }
        None
    }
    fn collect<I>(expr: &ScalarExpr<I>, pairs: &mut Vec<(ColumnId, ColumnId)>) {
        if let ScalarExpr::BoolAnd(terms) = expr {
            for term in terms {
                collect(term, pairs);
            }
        } else if let Some(pair) = equality(expr) {
            pairs.push(pair);
        }
    }
    let width = left.fields.len();
    let mut equalities = Vec::new();
    collect(predicate, &mut equalities);
    let pairs: Vec<_> = equalities
        .into_iter()
        .filter_map(|(a, b)| {
            let (a, b) = if a < width { (a, b) } else { (b, a) };
            if a < width && b >= width && b < width + right.fields.len() {
                Some((a, b - width))
            } else {
                None
            }
        })
        .collect();
    let constrained_left: Vec<_> = pairs.iter().map(|(left, _)| *left).collect();
    let constrained_right: Vec<_> = pairs.iter().map(|(_, right)| *right).collect();
    let is_unique = |schema: &Schema, columns: &[ColumnId]| {
        schema
            .unique_keys
            .iter()
            .any(|key| !key.is_empty() && key.iter().all(|column| columns.contains(column)))
    };
    let mut keys = Vec::new();
    if is_unique(right, &constrained_right) {
        keys.extend(left.unique_keys.clone());
    }
    if is_unique(left, &constrained_left) {
        keys.extend(
            right
                .unique_keys
                .iter()
                .map(|key| key.iter().map(|column| column + width).collect()),
        );
    }
    keys
}

/// Whether a `Filter` of `pred` over `child` selects whole summary states:
/// `child` is state and `pred` reads only its plain columns, such as group keys.
fn selects_states<I: OperatorInput>(child: &I, pred: &Predicate<I>) -> bool {
    child.result_kind() == OperatorResultKind::State
        && pred.0.columns_referenced().iter().all(|&column| {
            child
                .schema()
                .fields
                .get(column)
                .is_some_and(|field| field.is_plain())
        })
}

/// Whether a join keeps or drops whole states of `left` by their plain
/// (key) columns: a semi- or anti-join of summary states with a free variable
/// relation whose predicate reads no state column of `left` (the key
/// selection of the free variables rule R4). Example: the states kept per `(host,
/// user)` semi-joined with a free_variable relation on `host` keep the states of the
/// bound hosts.
fn selects_states_by_join<I: OperatorInput>(
    kind: &JoinKind,
    left: &I,
    right: &I,
    pred: &Predicate<I>,
) -> bool {
    let fields = &left.schema().fields;
    matches!(kind, JoinKind::Semi | JoinKind::Anti)
        && left.result_kind() == OperatorResultKind::State
        && right.operator().is_free_variable_relation()
        && pred
            .0
            .columns_referenced()
            .iter()
            .all(|&column| fields.get(column).is_none_or(|field| field.is_plain()))
}

fn readable(kind: OperatorResultKind) -> OperatorResultKind {
    match kind {
        OperatorResultKind::State => OperatorResultKind::Relation,
        other => other,
    }
}

/// Default output-column name for a projection item with no explicit alias:
/// a bare column keeps its (schema) name; anything else gets `col_{i}`.
fn default_proj_name<I: OperatorInput>(
    expr: &ScalarExpr<I>,
    idx: usize,
    schema: &Schema,
) -> String {
    match expr {
        ScalarExpr::Column(id) => schema
            .fields
            .get(*id)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| format!("col_{idx}")),
        _ => format!("col_{idx}"),
    }
}

/// Whether any aggregate measure has its own input predicate.
pub fn any_measure_filtered<C>(filters: &[Option<Predicate<C>>]) -> bool {
    filters.iter().any(Option::is_some)
}

/// Whether `value` is 0, for `skip_serializing_if`: a cover without an offset
/// leaves the field out of its JSON.
fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The values of an aggregate's `measures`, or the first free variable among them.
pub(crate) fn measure_values(
    measures: &[Slot<AggIntent>],
) -> Result<Vec<AggIntent>, &FreeVariableId> {
    measures
        .iter()
        .map(|measure| match measure {
            Slot::Value(measure) => Ok(measure.clone()),
            Slot::FreeVariable(free_variable) => Err(free_variable),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::operator::arguments::{
        AtModifier, VectorMatchKind, WindowFrameBound, WindowFrameOffset, WindowFrameUnits,
    };
    use crate::ir::scalar::expr_ir::{ArithmeticOpKind, CompareOpKind, ScalarValue};
    use crate::ir::scalar::ExprSemantics;

    fn col(name: &str, dtype: DataType, nullable: bool) -> Field {
        Field::plain(name, dtype, nullable)
    }

    fn node(op: NonASAPOp) -> Rc<OperatorNode> {
        OperatorNode::new_shared(crate::ir::Operator::NonASAP(op)).unwrap()
    }

    fn scan(
        columns: Vec<Field>,
        time_index: Option<ColumnId>,
        uk: Vec<Vec<ColumnId>>,
    ) -> NonASAPOp {
        NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "t".into(),
            },
            predicates: vec![],
            schema: Schema {
                fields: columns,
                time_index,
                unique_keys: uk,
                closed: true,
            },
        }
    }

    /// `[ts, value, job]` time-series leaf; open, as a PromQL leaf is.
    fn series_scan() -> NonASAPOp {
        NonASAPOp::Scan {
            source: Source::TimeSeries { metric: "m".into() },
            predicates: vec![],
            schema: Schema::with_time_index(
                vec![
                    col("ts", DataType::Timestamp, false),
                    col("value", DataType::Float64, false),
                    col("job", DataType::Utf8, true),
                ],
                0,
                vec![],
            ),
        }
    }

    fn item(alias: Option<&str>, expr: ScalarExpr) -> ProjectItem {
        ProjectItem {
            alias: alias.map(Into::into),
            expr,
        }
    }

    fn add(left: ScalarExpr, right: ScalarExpr) -> ScalarExpr {
        ScalarExpr::Arithmetic {
            op: ArithmeticOpKind::Add,
            left: Box::new(left),
            right: Box::new(right),
            semantics: ExprSemantics::Sql,
        }
    }

    fn project(cols: Vec<ProjectItem>, child: NonASAPOp) -> NonASAPOp {
        NonASAPOp::Project {
            cols,
            child: node(child),
        }
    }

    fn dedup_branch(columns: Vec<Field>) -> Rc<OperatorNode> {
        node(NonASAPOp::Dedup {
            cols: vec![0],
            child: node(scan(columns, None, vec![])),
        })
    }

    fn concat(children: Vec<Rc<OperatorNode>>) -> NonASAPOp {
        NonASAPOp::Concat { children }
    }

    fn rate_over(child: NonASAPOp) -> NonASAPOp {
        NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::PerEntity),
            measures: vec![Slot::Value(AggIntent::Rate)],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: node(child),
        }
    }

    /// An `Aggregate` read without `output_names` is rejected instead of
    /// getting an empty list that matches none of its measures; with its
    /// names it round-trips. E.g. `{"Aggregate": {"measures": ["Rate"],
    /// ...}}` with no `"output_names"` fails with a missing field.
    #[test]
    fn aggregate_output_names_are_required_when_deserialized() {
        let aggregate = rate_over(scan(
            vec![col("value", DataType::Float64, false)],
            None,
            vec![],
        ));
        let json = serde_json::to_value(&aggregate).unwrap();
        let read_back: NonASAPOp = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(read_back, aggregate);

        let mut without_names = json;
        without_names["Aggregate"]
            .as_object_mut()
            .unwrap()
            .remove("output_names")
            .unwrap();
        let error = serde_json::from_value::<NonASAPOp>(without_names).unwrap_err();
        assert!(
            error.to_string().contains("missing field `output_names`"),
            "{error}"
        );
    }

    #[test]
    fn project_preserves_unique_keys_that_are_passed_through() {
        let input = scan(
            vec![
                col("tenant", DataType::Utf8, false),
                col("region", DataType::Utf8, false),
                col("value", DataType::Int64, false),
            ],
            None,
            vec![vec![0, 1]],
        );
        let projected = project(
            vec![
                item(Some("r"), ScalarExpr::Column(1)),
                item(Some("t"), ScalarExpr::Column(0)),
                item(
                    None,
                    add(
                        ScalarExpr::Column(2),
                        ScalarExpr::Literal(ScalarValue::Int64(1)),
                    ),
                ),
            ],
            input,
        );
        assert_eq!(
            projected.output_schema().unwrap().unique_keys,
            vec![vec![1, 0]]
        );
    }

    #[test]
    fn project_drops_a_unique_key_when_a_key_column_is_omitted() {
        let input = scan(
            vec![
                col("tenant", DataType::Utf8, false),
                col("region", DataType::Utf8, false),
            ],
            None,
            vec![vec![0, 1]],
        );
        let projected = project(vec![item(None, ScalarExpr::Column(0))], input);
        assert!(projected.output_schema().unwrap().unique_keys.is_empty());
    }

    #[test]
    fn project_retypes_and_renames_per_item() {
        let child = scan(
            vec![
                col("ts", DataType::Timestamp, false),
                col("host", DataType::Utf8, false),
                col("value", DataType::Float64, false),
            ],
            Some(0),
            vec![vec![0, 1]],
        );
        let q = project(
            vec![
                // A bare column keeps its name and type.
                item(None, ScalarExpr::Column(1)),
                item(
                    Some("dbl"),
                    add(ScalarExpr::Column(2), ScalarExpr::Column(2)),
                ),
                // A comparison is a nullable Bool under 3-valued logic.
                item(
                    Some("flag"),
                    ScalarExpr::Compare {
                        left: Box::new(ScalarExpr::Column(2)),
                        op: CompareOpKind::Gt,
                        right: Box::new(ScalarExpr::Literal(ScalarValue::Float64(0.0))),
                        semantics: ExprSemantics::Sql,
                    },
                ),
            ],
            child,
        );
        let s = q.output_schema().unwrap();
        assert_eq!(s.fields.len(), 3);
        assert_eq!(s.fields[0], col("host", DataType::Utf8, false));
        assert_eq!(s.fields[1], col("dbl", DataType::Float64, false));
        assert_eq!(s.fields[2], col("flag", DataType::Bool, false));
        // `ts` is not retained: no time axis, and the key is lost.
        assert!(s.time_index.is_none());
        assert!(s.unique_keys.is_empty());
    }

    #[test]
    fn project_keeps_time_index_when_ts_passed_through() {
        let child = scan(
            vec![
                col("ts", DataType::Timestamp, false),
                col("value", DataType::Float64, false),
            ],
            Some(0),
            vec![],
        );
        let q = project(
            vec![
                item(None, ScalarExpr::Column(1)),
                item(None, ScalarExpr::Column(0)),
            ],
            child,
        );
        let s = q.output_schema().unwrap();
        assert_eq!(s.fields[0].name, "value");
        assert_eq!(s.fields[1].name, "ts");
        assert_eq!(s.time_index, Some(1));
    }

    #[test]
    fn legacy_window_json_without_frame_deserializes_as_unspecified() {
        let window = NonASAPOp::SQLWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            partition_by: GroupKeys::by(vec![]),
            order_by: vec![],
            frame: Some(WindowFrame {
                units: WindowFrameUnits::Range,
                start_bound: WindowFrameBound::Preceding(WindowFrameOffset::Scalar(
                    ScalarValue::Null,
                )),
                end_bound: WindowFrameBound::CurrentRow,
            }),
            output_name: "row_number".into(),
            child: node(scan(vec![col("v", DataType::Int64, false)], None, vec![])),
        };
        let mut json = serde_json::to_value(window).unwrap();
        json.get_mut("SQLWindowFunc")
            .and_then(serde_json::Value::as_object_mut)
            .unwrap()
            .remove("frame");
        let decoded: NonASAPOp = serde_json::from_value(json).unwrap();
        assert!(matches!(
            decoded,
            NonASAPOp::SQLWindowFunc { frame: None, .. }
        ));
    }

    /// A row can appear in more than one branch, so no branch's unique key is
    /// a key of the union — `unique_keys` feeds CSE's sharing legality check.
    #[test]
    fn merge_drops_the_branches_unique_keys() {
        let branch = || {
            dedup_branch(vec![
                col("k", DataType::Utf8, false),
                col("v", DataType::Int64, false),
            ])
        };
        assert_eq!(
            branch().schema.unique_keys,
            vec![vec![0]],
            "a Dedup branch does have a unique key on its own"
        );
        let schema = concat(vec![branch(), branch()]).output_schema().unwrap();
        assert!(
            schema.unique_keys.is_empty(),
            "the union of two deduplicated branches is not deduplicated"
        );
        assert_eq!(schema.fields.len(), 2, "column shape is the first branch's");
    }

    #[test]
    fn merge_and_setop_agree_on_unique_keys() {
        let branch = || dedup_branch(vec![col("k", DataType::Utf8, false)]);
        let merged = concat(vec![branch(), branch()]);
        let setop = NonASAPOp::SetOp {
            kind: RelationalSetOpKind::Union,
            all: true,
            left: branch(),
            right: branch(),
        };
        assert_eq!(
            merged.output_schema().unwrap().unique_keys,
            setop.output_schema().unwrap().unique_keys,
        );
    }

    #[test]
    fn an_empty_merge_has_no_schema() {
        assert!(matches!(
            concat(vec![]).output_schema(),
            Err(SchemaDerivationError::EmptyConcat)
        ));
    }

    /// A `Concat` never claims a unique key.
    #[test]
    fn concat_never_claims_a_unique_key() {
        let branch = || dedup_branch(vec![col("k", DataType::Utf8, false)]);
        assert!(concat(vec![branch(), branch()])
            .output_schema()
            .unwrap()
            .unique_keys
            .is_empty());
    }

    #[test]
    fn without_aggregate_keeps_open_schema_minus_excluded() {
        // `sum without (instance) (m)` over `[ts, value, instance, job]`.
        let leaf = NonASAPOp::Scan {
            source: Source::TimeSeries { metric: "m".into() },
            predicates: vec![],
            schema: Schema::with_time_index(
                vec![
                    col("ts", DataType::Timestamp, false),
                    col("value", DataType::Float64, false),
                    col("instance", DataType::Utf8, true),
                    col("job", DataType::Utf8, true),
                ],
                0,
                vec![],
            ),
        };
        let agg = NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::Reduce(GroupKeys::without(vec![2]))),
            measures: vec![Slot::Value(AggIntent::Sum { col: None })],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: node(leaf),
        };
        let s = agg.output_schema().unwrap();
        let names: Vec<_> = s.fields.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["job", "sum"], "kept `job`, dropped `instance`");
        assert!(!s.closed, "a `without` result stays open");
        assert!(s.time_index.is_none());
        assert!(s.unique_keys.is_empty(), "kept set unknown → no unique key");
    }

    #[test]
    fn time_shift_is_schema_pass_through() {
        let leaf = node(scan(
            vec![
                col("ts", DataType::Timestamp, false),
                col("value", DataType::Float64, false),
                col("job", DataType::Utf8, true),
            ],
            Some(0),
            vec![],
        ));
        let shifted = NonASAPOp::TimeShift {
            shift: TimeShift {
                offset_ms: 3_600_000,
                at: Some(AtModifier::Timestamp(1_609_746_000_000)),
            },
            child: Rc::clone(&leaf),
        };
        assert_eq!(shifted.output_schema().unwrap(), leaf.schema);
    }

    /// `rate` and `*_over_time` are per-series: every label survives and only
    /// the sample value is replaced (kept named `value`).
    #[test]
    fn per_series_reductions_preserve_labels() {
        for measure in [AggIntent::Rate, AggIntent::Avg { col: None }] {
            let reduced = NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::PerEntity),
                measures: vec![Slot::Value(measure)],
                output_names: vec![String::new()],
                filters: vec![],
                having: None,
                child: node(NonASAPOp::TimeRange {
                    range: Slot::Value(Duration::from_secs(300)),
                    kind: TimeRangeKind::Range,
                    child: node(series_scan()),
                }),
            };
            let s = reduced.output_schema().unwrap();
            let names: Vec<_> = s.fields.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, vec!["ts", "value", "job"]);
            assert_eq!(s.time_index, Some(0));
        }
    }

    /// An open leaf stays open through a per-series `rate` and is frozen to
    /// closed by a cross-series aggregate.
    #[test]
    fn completeness_open_leaf_freezes_to_closed_at_cross_series_aggregate() {
        let leaf = series_scan();
        assert!(
            !leaf.output_schema().unwrap().closed,
            "schemaless leaf is open"
        );
        let rate = rate_over(leaf);
        assert!(!rate.output_schema().unwrap().closed, "rate stays open");
        let sum_by_job = NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::by(vec![2])),
            measures: vec![Slot::Value(AggIntent::Sum { col: None })],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: node(rate),
        };
        assert!(sum_by_job.output_schema().unwrap().closed);
    }

    fn join(kind: JoinKind) -> NonASAPOp {
        NonASAPOp::Join {
            kind,
            pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
            left: node(scan(
                vec![col("a", DataType::Int64, false)],
                None,
                vec![vec![0]],
            )),
            right: node(scan(vec![col("b", DataType::Utf8, false)], None, vec![])),
        }
    }

    /// Joining two unique grouped states preserves either side's grouping key;
    /// a non-unique producer must not acquire the same no-fanout certificate.
    #[test]
    fn grouped_state_join_preserves_only_proven_unique_keys() {
        let left = node(scan(
            vec![col("key", DataType::Int64, true)],
            None,
            vec![vec![0]],
        ));
        let right = node(scan(
            vec![col("key", DataType::Int64, true)],
            None,
            vec![vec![0]],
        ));
        let equal = ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(0)),
            op: CompareOpKind::Eq,
            right: Box::new(ScalarExpr::Column(1)),
            semantics: ExprSemantics::Sql,
        };
        let null_safe = ScalarExpr::BoolOr(vec![
            equal.clone(),
            ScalarExpr::BoolAnd(vec![
                ScalarExpr::IsNull(Box::new(ScalarExpr::Column(0))),
                ScalarExpr::IsNull(Box::new(ScalarExpr::Column(1))),
            ]),
        ]);
        let joined = NonASAPOp::Join {
            kind: JoinKind::Inner,
            pred: Predicate(ScalarExpr::BoolAnd(vec![null_safe])),
            left: left.clone(),
            right,
        };
        assert_eq!(
            joined.output_schema().unwrap().unique_keys,
            vec![vec![0], vec![1]]
        );
        let duplicates = node(scan(vec![col("key", DataType::Int64, true)], None, vec![]));
        let fanout = NonASAPOp::Join {
            kind: JoinKind::Inner,
            pred: Predicate(equal),
            left,
            right: duplicates,
        };
        assert!(fanout.output_schema().unwrap().unique_keys.is_empty());
    }

    /// A partial composite key or a disjunctive non-equality escape can fan out.
    #[test]
    fn join_key_proof_requires_complete_unconditional_equality() {
        let schema = Schema {
            fields: vec![
                col("a", DataType::Int64, true),
                col("b", DataType::Int64, true),
            ],
            time_index: None,
            unique_keys: vec![vec![0, 1]],
            closed: true,
        };
        let equal = |left, right| ScalarExpr::<Rc<OperatorNode>>::Compare {
            left: Box::new(ScalarExpr::Column(left)),
            op: CompareOpKind::Eq,
            right: Box::new(ScalarExpr::Column(right)),
            semantics: ExprSemantics::Sql,
        };
        assert!(inner_join_unique_keys(&equal(0, 2), &schema, &schema).is_empty());
        let complete = ScalarExpr::BoolAnd(vec![equal(0, 2), equal(1, 3)]);
        assert_eq!(
            inner_join_unique_keys(&complete, &schema, &schema),
            vec![vec![0, 1], vec![2, 3]]
        );
        let escape = ScalarExpr::BoolOr(vec![
            complete,
            ScalarExpr::Literal(ScalarValue::Boolean(true)),
        ]);
        assert!(inner_join_unique_keys(&escape, &schema, &schema).is_empty());
    }

    #[test]
    fn inner_join_concatenates_both_sides() {
        let s = join(JoinKind::Inner).output_schema().unwrap();
        assert_eq!(
            s.fields,
            vec![
                col("a", DataType::Int64, false),
                col("b", DataType::Utf8, false)
            ]
        );
        assert!(
            s.unique_keys.is_empty(),
            "post-join row identity not provable"
        );
    }

    #[test]
    fn left_join_makes_right_side_nullable() {
        let s = join(JoinKind::Left).output_schema().unwrap();
        assert!(!s.fields[0].nullable);
        assert!(s.fields[1].nullable);
    }

    #[test]
    fn full_join_makes_both_sides_nullable() {
        let s = join(JoinKind::Full).output_schema().unwrap();
        assert!(s.fields[0].nullable);
        assert!(s.fields[1].nullable);
    }

    #[test]
    fn setop_takes_left_shape_and_drops_unique_keys() {
        let side = || {
            node(scan(
                vec![
                    col("k", DataType::Utf8, false),
                    col("v", DataType::Int64, false),
                ],
                None,
                vec![vec![0]],
            ))
        };
        let s = NonASAPOp::SetOp {
            kind: RelationalSetOpKind::Union,
            all: false,
            left: side(),
            right: side(),
        }
        .output_schema()
        .unwrap();
        assert_eq!(s.fields.len(), 2);
        assert_eq!(s.fields[0].name, "k");
        assert!(
            s.unique_keys.is_empty(),
            "UNION does not preserve row identity"
        );
    }

    /// Standalone constants are scalar roots and carry no operator schema.
    #[test]
    fn constant_is_a_scalar_root() {
        let root = crate::ir::QueryRoot::Scalar(ScalarExpr::literal_f64(42.0));
        assert!(root.as_operator().is_none());
    }

    /// `<vector> op <scalar>` takes the vector side's schema; the vector
    /// match modifier is kept on the operator.
    #[test]
    fn binary_op_schema_follows_the_vector_side_over_a_scalar_bridge() {
        let vector = node(scan(
            vec![
                col("host", DataType::Utf8, false),
                col("value", DataType::Float64, false),
            ],
            None,
            vec![],
        ));
        let vm = VectorMatch {
            kind: VectorMatchKind::On,
            labels: vec!["host".into()],
            grouping: None,
        };
        let op = NonASAPOp::BinaryOp {
            operator: BinaryOperator {
                checked_relative_division: false,
                checked_finite_division: false,
                kind: BinaryOpKind::Compare(CompareOpKind::Gt),
                vector_match: Some(vm.clone()),
            },
            return_bool: false,
            lhs: Rc::clone(&vector),
            rhs: Rc::clone(&vector),
        };
        assert_eq!(op.output_schema().unwrap(), vector.schema);
        let NonASAPOp::BinaryOp { operator, .. } = &op else {
            unreachable!()
        };
        assert_eq!(operator.vector_match.as_ref(), Some(&vm));
    }

    /// For every operator whose scalar expressions read operator nodes,
    /// `map_children` calls `f` in [`NonASAPOp::children`] order (direct
    /// inputs, then each node its scalar expressions read, as
    /// `ScalarExpr::operator_refs` lists them), so a caller may hand out
    /// replacements by position. Example: `Filter` over node 1 with
    /// predicate `s(11) IN (SELECT … node 12) AND s(13)` sees 1, 12, 11,
    /// 13: an `IN` lists its subquery before the nodes its left side reads.
    #[test]
    fn map_children_calls_f_in_children_order() {
        let read = |id: u32| ScalarExpr::ScalarSubquery(id);
        let in_and = |a: u32, b: u32, c: u32| {
            ScalarExpr::BoolAnd(vec![
                ScalarExpr::InSubquery {
                    expr: Box::new(read(a)),
                    subquery: b,
                    negated: false,
                },
                read(c),
            ])
        };
        let key = |id: u32| SortKey {
            expr: in_and(id, id + 1, id + 2),
            ascending: true,
            nulls_first: false,
        };
        let empty_schema = Schema {
            fields: vec![],
            time_index: None,
            unique_keys: vec![],
            closed: true,
        };
        let operators: Vec<NonASAPOp<u32>> = vec![
            NonASAPOp::Scan {
                source: Source::Table {
                    table_ref: "t".into(),
                },
                predicates: vec![Predicate(in_and(11, 12, 13)), Predicate(read(14))],
                schema: empty_schema.clone(),
            },
            NonASAPOp::Values {
                rows: vec![vec![in_and(11, 12, 13)], vec![read(14)]],
                schema: empty_schema,
            },
            NonASAPOp::Filter {
                pred: Predicate(in_and(11, 12, 13)),
                child: 1,
            },
            NonASAPOp::Project {
                cols: vec![
                    ProjectItem {
                        alias: None,
                        expr: in_and(11, 12, 13),
                    },
                    ProjectItem {
                        alias: None,
                        expr: read(14),
                    },
                ],
                child: 1,
            },
            NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::PerEntity),
                measures: vec![],
                output_names: vec![],
                filters: vec![Some(Predicate(in_and(11, 12, 13))), None],
                having: Some(Predicate(read(14))),
                child: 1,
            },
            NonASAPOp::Join {
                kind: JoinKind::Inner,
                pred: Predicate(in_and(11, 12, 13)),
                left: 1,
                right: 2,
            },
            NonASAPOp::Sort {
                keys: vec![key(11), key(14)],
                partition_by: GroupKeys::by(vec![]),
                child: 1,
            },
            NonASAPOp::SQLWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![in_and(11, 12, 13)],
                partition_by: GroupKeys::by(vec![]),
                order_by: vec![key(14)],
                frame: None,
                output_name: "w".into(),
                child: 1,
            },
            NonASAPOp::PromqlVectorFromScalar(in_and(11, 12, 13)),
            NonASAPOp::PromqlRelabel {
                dst: "d".into(),
                value: in_and(11, 12, 13),
                child: 1,
            },
        ];
        for operator in &operators {
            let mut seen = Vec::new();
            operator.map_children(|&id| {
                seen.push(id);
                id
            });
            let children: Vec<u32> = operator.children().into_iter().copied().collect();
            assert_eq!(seen, children, "{operator:?}");
        }
        assert_eq!(operators[2].children(), vec![&1, &12, &11, &13]);
    }

    /// A semi- or anti-join with a free variable relation keeps `left`'s unique
    /// keys (an `Aggregate`'s `host` over a `HAVING n > $theta` free variable); a
    /// semi-join with any other relation keeps none.
    #[test]
    fn a_free_variable_semi_or_anti_join_keeps_the_left_unique_keys() {
        let left = || {
            node(scan(
                vec![
                    col("host", DataType::Utf8, false),
                    col("n", DataType::Int64, false),
                ],
                None,
                vec![vec![0]],
            ))
        };
        let free_variable = node(NonASAPOp::FreeVariableRelation {
            id: FreeVariableId::new("ddos.theta"),
            schema: Schema::new(vec![col("theta", DataType::Int64, false)]),
        });
        let other = node(scan(
            vec![col("theta", DataType::Int64, false)],
            None,
            vec![],
        ));
        let join = |kind, right: &Rc<OperatorNode>| {
            node(NonASAPOp::Join {
                kind,
                pred: Predicate(ScalarExpr::Compare {
                    left: Box::new(ScalarExpr::Column(1)),
                    op: CompareOpKind::Gt,
                    right: Box::new(ScalarExpr::Column(2)),
                    semantics: ExprSemantics::Sql,
                }),
                left: left(),
                right: right.clone(),
            })
        };
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            assert_eq!(
                join(kind.clone(), &free_variable).schema().unique_keys,
                vec![vec![0]]
            );
            assert!(join(kind, &other).schema().unique_keys.is_empty());
        }
    }
}
