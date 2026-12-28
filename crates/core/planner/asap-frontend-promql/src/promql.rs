//! PromQL string → the name-based
//! [`UnresolvedOp`](asap_frontend_common::UnresolvedOp) tree.
//!
//! - **Parsing** is delegated to `promql-parser` 0.8.
//! - **Lowering** builds *directly in canonical shape* here (issue ProjectASAP/ASAPPlanner#179): the
//!   walk interprets PromQL semantics (range vectors, aggregate operators,
//!   label matchers) and emits `UnresolvedOp` / `UnresolvedScalar` nodes with
//!   unresolved `ColumnRef`s — the same tree shape
//!   [`resolve_root`](asap_frontend_common::resolve_root) later binds to the
//!   positional [`OperatorNode`](asap_types::ir::OperatorNode) DAG. The structural decisions a
//!   separate converter stage would otherwise have to make (heavy-hitter
//!   `topk` recognition, the `PerEntity`/`Reduce` reduction choice,
//!   `without(...)` grouping) are made right here, since a front end
//!   building this shape already knows the answer at parse time — see
//!   `reduction_for` and `mark_without`. `resolve_root` is left with exactly
//!   the schema-*dependent* work: binding every `ColumnRef` to its
//!   positional `ColumnId`.
//!
//! # PromQL → canonical unresolved-DAG mapping (summary)
//!
//! | PromQL | Canonical shape |
//! |---|---|
//! | `quantile_over_time(φ, m{f}[w])` | `Aggregate{[Quantile(φ)], TimeRange{w, Scan{predicates}}}` |
//! | `histogram_quantile(φ, v)` | `Aggregate{without(le), [HistogramQuantile(φ, le)]}` — cumulative-bucket interpolation of float samples, as the PromQL spec reads them; `v` reading a metric declared a native histogram or a Prometheus summary is rejected |
//! | `histogram_quantiles(v, "l", φ…)` | `Concat{PromqlRelabel{l=φᵢ, <the histogram_quantile(φᵢ, v) branch>}…}` — one branch per φ (issue ProjectASAP/ASAPPlanner#109) |
//! | `histogram_count/sum/avg/stddev/stdvar(v)`, `histogram_fraction(l,u,v)` | **rejected** — native histogram samples have no IR representation, and `histogram_fraction` over classic `_bucket` series is not lowered (issue ProjectASAP/ASAPPlanner#43) |
//! | `OUTER_op(inner_func(m[w]))` (e.g. `sum(rate(m[w]))`) | `Aggregate{[OUTER_op]}` over `Aggregate{[inner_func]}` — two levels |
//! | `OUTER_op(<any expr>)` (e.g. `max(sum by (job) (rate(m[w])))`, `sum(rate(a[w]) + rate(b[w]))`) | `Aggregate{[OUTER_op]}` over the fully-lowered `<any expr>` — arbitrary function nesting (issue ProjectASAP/ASAPPlanner#27) |
//! | `topk(k, <non-count expr>)` / `bottomk(k, <any expr>)` | `Sort{value} → Limit{k}` over the fully-lowered argument |
//! | `avg/min/max/sum_over_time(m[w])` | `Aggregate{[Avg/Min/Max/Sum], TimeRange{w}}` |
//! | `stddev/stdvar_over_time(m[w])` | `Aggregate{[StdDev/Variance], TimeRange{w}}` |
//! | `count_over_time(m[w])` | `Aggregate{[Count], TimeRange{w}}` |
//! | `last/first/mad/ts_of_min/ts_of_max/ts_of_first/ts_of_last_over_time(m[w])` | `Aggregate{[Last/First/Mad/TsOf…OverTime], TimeRange{w}}` — per-series range reducers (issue ProjectASAP/ASAPPlanner#51) |
//! | `sort`/`sort_desc(v)`, `sort_by_label[_desc](v,"l"…)` | `Sort{value \| label…}` (no `Limit`) — row-preserving reorder (issue ProjectASAP/ASAPPlanner#51); `min_of`/`max_of` scalar reducers → ProjectASAP/ASAPPlanner#89 |
//! | `rate(m[w])` / `irate(m[w])` | `Aggregate{[Rate/IRate], TimeRange{w}}` — distinct function identities; shared physical machinery is a later realization choice |
//! | `increase(m[w])` | `Aggregate{[Increase], TimeRange{w}}` |
//! | `changes`/`delta`/`idelta`/`deriv`/`resets`/`predict_linear`/`double_exponential_smoothing`(`m[w]`, …) | `Aggregate{[Changes/Delta/…], TimeRange{w}}` — per-series counter-derivative intents (issue ProjectASAP/ASAPPlanner#44) |
//! | `absent(v)` | `Aggregate{by(), [Absent{labels}]}` — one sample of value 1 when `v` is empty, labelled with `v`'s equality matchers (issue ProjectASAP/ASAPPlanner#47) |
//! | `absent_over_time(m[w])` / `present_over_time(m[w])` | `Aggregate{[AbsentOverTime/PresentOverTime]}` — per-series presence intents (issue ProjectASAP/ASAPPlanner#47) |
//! | `abs`/`ceil`/`sqrt`/`ln`/`clamp*`/`round`/trig(`v`), `pi()` | typed scalar `Project` (issue ProjectASAP/ASAPPlanner#45); `pi()` → a `ScalarExpr::Literal` root |
//! | `time()` / `timestamp`/`hour`/`day_of_week`/… (`v`) | `ScalarExpr::EvalTimestamp` root / `Aggregate{[TimeFn(f)]}` (issue ProjectASAP/ASAPPlanner#46) |
//! | `vector(s)` / `scalar(v)` | `PromqlVectorFromScalar(s)` / `ScalarExpr::PromqlScalarFromVector(v)` — the scalar⇄vector bridges (issue ProjectASAP/ASAPPlanner#48) |
//! | `<scalar> op <scalar>` (`time() - 1`, `1 < bool 2`, `-time()`) | `ScalarExpr::{Arithmetic, Case, Negative}` — a scalar expression, never an operator |
//! | `v op <scalar>`, `a op bool b`, `v > bool 0` | `Project`/`Filter` with owned scalar expressions; vector/vector uses `BinaryOp{return_bool}` |
//! | `label_replace(v,…)` / `label_join(v,…)` | `PromqlRelabel{dst, value}` — per-series label rewrite; value unchanged (issue ProjectASAP/ASAPPlanner#50) |
//! | `info(v, [selector])` | `PromqlInfoEnrich{selector}` — label-enrichment join against the info metric(s); join keys resolved during post-ASAP binding (issue ProjectASAP/ASAPPlanner#84) |
//! | `group` / `offset` / `@` / `info` | **rejected** — distinct semantics with no intent-algebra representation yet (`info` label-join → ProjectASAP/ASAPPlanner#84) |
//! | `OUTER by (dims) (…)` | `Aggregate.reduction = Reduce(by = dims)` (generic `topk by`/`bottomk` grouping → `Sort.partition_by`) |
//! | `count by (d) (…)` | `Aggregate{[Count], …}` |
//! | `group(v)` / `count_values("l", v)` | `Aggregate{[Group]}` (constant 1) / `Aggregate{[CountValues{l}]}` (group-by-value + count, new label `l`) — issue ProjectASAP/ASAPPlanner#49 |
//! | `limitk(k, v)` / `limit_ratio(r, v)` | `PromqlSeriesSample{LimitK(k) \| LimitRatio(r)}` — series-sampling selection, whole series kept unchanged (issue ProjectASAP/ASAPPlanner#86) |
//! | `topk(k, count_over_time(…))` / `topk(k, sum_over_time(…))` | `Aggregate{[TopK{k}]}` (heavy-hitter intent) over the explicit inner `Aggregate{[Count/Sum]}` |
//! | `topk(k, sum by (G) (count_over_time\|sum_over_time\|rate\|increase\|irate(…)))` | `Aggregate{[TopK{k}]}` over the explicit grouped `Aggregate{[Sum]}` and per-series aggregate |
//! | `topk(k, <other>)` / `bottomk(k, …)` | `Sort{value} → Limit{k}` |
//! | `m{f}` / `m{f}[w]` | `TimeRange{ingestion, Instant, Scan{predicates}}` / `TimeRange{w, Range, Scan}` |
//! | `a OP b` | `BinaryOp{vector_match}` |
//! | `expr[r:res]` | `PromqlSubquery{r, res}` |
//! | `<selector> offset <d>` / `<selector> @ <ts>` | `TimeShift{shift}` over the selector's `Scan` — pass-through schema; a ranged selector shifts under its `TimeRange` (issue ProjectASAP/ASAPPlanner#40) |
//! | `<selector> @ start()`/`end()` (also a subquery's) | `TimeShift{at: Start \| End}` above the selector `X`, lowered without the `@` (its offset stays in `X`), so `X` is the group of the same selector without `@` |

use asap_types::ir::Slot;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime};

use promql_parser::label::{MatchOp, Matcher};
use promql_parser::parser::value::ValueType;
use promql_parser::parser::{
    self, token, AggregateExpr, AtModifier as ParserAtModifier, BinaryExpr, Call, Expr,
    LabelModifier, Offset, VectorMatchCardinality, VectorSelector,
};

use asap_frontend_common::{
    UnresolvedOp as Unresolved, UnresolvedScalar as Scalar, UnresolvedSortKey,
};
use asap_types::ir::operator::agg_intent::{topk, AggIntent, TimeFunc};
use asap_types::ir::operator::arguments::{
    AtModifier, BinaryOpKind, GroupKeys, GroupSide, PromQLVectorSetOpKind, Reduction, Source,
    TimeShift, VectorGrouping, VectorMatch, VectorMatchKind,
};
use asap_types::ir::{ExprSemantics, TimeRangeKind};

use asap_types::ir::operator::{InfoMatcher, SampleKind};
use asap_types::ir::scalar::{ArithmeticOpKind, ColumnRef, CompareOpKind, Predicate, ScalarValue};
use asap_types::workload::{PrometheusMetricType, WorkloadError};

/// Every scalar expression this front end builds follows PromQL's numeric rules.
const PROMQL: ExprSemantics = ExprSemantics::Promql;

use crate::error::PromqlError as LoweringError;

type Result<T> = std::result::Result<T, LoweringError>;

/// Parses and lowers (→ the canonical, unresolved DAG) a PromQL query string.
pub(crate) struct PromqlLowerer<'a> {
    /// What a bare instant selector over a metric looks back; `None` when
    /// the metric declares no sample interval.
    sample_interval_of: &'a dyn Fn(&str) -> Option<Duration>,
    /// The query's range-evaluation span in ms, 0 for an instant query:
    /// `@ start()` is the request's end minus it ([`Self::anchored`]).
    span_ms: i64,
}

#[derive(Debug, Clone)]
enum Outer {
    None,
    /// A reducing aggregation (`sum`/`count`/`quantile`/`count_values`/…).
    Reduce(AggIntent<ColumnRef>),
    TopK {
        k: u64,
        descending: bool,
    },
    /// `limitk`/`limit_ratio` — series-sampling selection (issue ProjectASAP/ASAPPlanner#86).
    Sample {
        kind: SampleKind,
    },
}

struct Inner {
    metric: String,
    matchers: Vec<Scalar>,
    window: Option<Duration>,
    func: Option<AggIntent<ColumnRef>>,
    /// `offset` / `@` on the selector, carried to the `Source` (issue ProjectASAP/ASAPPlanner#40).
    shift: TimeShift,
}

/// Maximum PromQL expression nesting depth the walker accepts. Real queries
/// nest only a handful deep; this bounds the recursive descent (`walk` and the
/// mutually-recursive helpers) so a pathologically nested query is rejected
/// rather than overflowing the stack.
const MAX_DEPTH: usize = 256;

impl PromqlLowerer<'_> {
    /// Lower `query`; a bare instant selector over metric `m` reads the
    /// latest sample within `sample_interval_of(m)`, and fails with
    /// [`WorkloadError::MissingSampleInterval`] when it is `None`.
    /// `metric_type_of(m)` is `m`'s declared type: a native histogram is
    /// rejected wherever it is read, and `histogram_quantile` input is
    /// checked by [`check_histogram_quantile_input`]. `span_ms` is the
    /// query's range-evaluation span (0 for an instant query), which
    /// `@ start()` is lowered with ([`Self::anchored`]).
    pub(crate) fn lower_query(
        query: &str,
        span_ms: u64,
        sample_interval_of: &dyn Fn(&str) -> Option<Duration>,
        metric_type_of: &dyn Fn(&str) -> Option<PrometheusMetricType>,
    ) -> Result<asap_types::ir::QueryRoot> {
        let ast = parser::parse(query).map_err(LoweringError::Parse)?;
        check_depth(&ast, MAX_DEPTH)?;
        let mut metrics = Vec::new();
        collect_metric_names(&ast, &mut metrics);
        let span_ms = i64::try_from(span_ms).map_err(|_| {
            LoweringError::UnsupportedFeature("a range span over i64::MAX ms".into())
        })?;
        let lowerer = PromqlLowerer {
            sample_interval_of,
            span_ms,
        };
        if metrics
            .iter()
            .any(|metric| metric_type_of(metric) == Some(PrometheusMetricType::NativeHistogram))
        {
            return Err(LoweringError::UnsupportedFeature(
                NATIVE_HISTOGRAM_UNSUPPORTED.into(),
            ));
        }
        for (_, metric) in
            call_argument_metrics(&ast, &["histogram_quantile", "histogram_quantiles"])
        {
            check_histogram_quantile_input(metric_type_of(&metric))?;
        }

        if ast.value_type() == ValueType::Scalar {
            Ok(asap_types::ir::QueryRoot::Scalar(
                asap_frontend_common::resolve_scalar_root(&lowerer.lower_scalar(&ast)?)?,
            ))
        } else {
            Ok(asap_types::ir::QueryRoot::Operator(
                asap_frontend_common::resolve_root(&lowerer.walk(&ast)?)?,
            ))
        }
    }

    /// `metric`'s sample interval, which a bare instant selector over it needs.
    fn sample_interval(&self, metric: &str) -> Result<Duration> {
        (self.sample_interval_of)(metric).ok_or(LoweringError::InvalidWorkload(
            WorkloadError::MissingSampleInterval,
        ))
    }

    fn walk(&self, expr: &Expr) -> Result<Unresolved> {
        // A scalar-typed expression (`5`, `time() - 1`, `scalar(v)`, `1 < bool 2`)
        // is a scalar expression at an operator position, never an operator tree.
        if expr.value_type() == ValueType::Scalar {
            return Err(LoweringError::UnsupportedFeature(
                "scalar root requires query-root lowering".into(),
            ));
        }
        match expr {
            Expr::Aggregate(agg) => self.walk_aggregate(agg),
            Expr::Call(call) => match call.func.name {
                name if name.starts_with("histogram_") => self.walk_histogram(call),
                // Element-wise math / trig (issue ProjectASAP/ASAPPlanner#45).
                "abs" | "ceil" | "floor" | "exp" | "ln" | "log2" | "log10" | "sqrt" | "sgn"
                | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh"
                | "asinh" | "acosh" | "atanh" | "deg" | "rad" | "round" | "clamp" | "clamp_min"
                | "clamp_max" => self.walk_math(call),
                // Presence (issue ProjectASAP/ASAPPlanner#47).
                "absent" | "absent_over_time" | "present_over_time" => self.walk_presence(call),
                // Calendar functions (issue ProjectASAP/ASAPPlanner#46); `time()` is scalar-typed and
                // lowers in `lower_scalar`.
                "timestamp" | "minute" | "hour" | "day_of_week" | "day_of_month"
                | "day_of_year" | "month" | "year" | "days_in_month" => self.walk_time(call),
                // Scalar→vector conversion (issue ProjectASAP/ASAPPlanner#48); `scalar(v)` is
                // scalar-typed and lowers in `lower_scalar`.
                "vector" => self.walk_typeconv(call),
                // Label rewrites (issue ProjectASAP/ASAPPlanner#50).
                "label_replace" | "label_join" => self.walk_label(call),
                // Instant-vector reordering (issue ProjectASAP/ASAPPlanner#51).
                "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc" => {
                    self.walk_sort(call)
                }
                // A label-enrichment join, not a type conversion (ProjectASAP/ASAPPlanner#84).
                "info" => self.walk_info(call),
                _ => self.walk_call(call),
            },
            Expr::Binary(bin) => self.walk_binary(bin),
            Expr::Paren(p) => self.walk(&p.expr),
            // `UnaryExpr` is built only by negation (`Neg`); unary `+` is folded to
            // identity and `-<literal>` to a negated `NumberLiteral`. A scalar
            // operand was dispatched to `lower_scalar` above (→ `Negative`), so this
            // is a vector projection. Like other value-changing operations,
            // Prometheus drops the metric name on vector negation.
            Expr::Unary(u) => Ok(Unresolved::PromqlMap {
                child: Rc::new(self.walk(&u.expr)?),
                sample: Scalar::Negative {
                    expr: Box::new(Scalar::Column(ColumnRef::SampleValue)),
                    semantics: ExprSemantics::Promql,
                },
                drop_metric_name: true,
            }),
            Expr::Subquery(sq) => {
                let subquery = Unresolved::PromqlSubquery {
                    range: sq.range,
                    resolution: sq.step,
                    child: Rc::new(self.walk(&sq.expr)?),
                };
                // `offset`/`@` move the whole subquery, including its step grid.
                let shift = time_shift(sq.offset.as_ref(), sq.at.as_ref())?;
                Ok(self.anchored(shift, |shift| {
                    if shift.is_identity() {
                        subquery
                    } else {
                        Unresolved::TimeShift {
                            shift,
                            child: Rc::new(subquery),
                        }
                    }
                }))
            }
            Expr::VectorSelector(vs) => {
                let (metric, matchers, shift) = vs_parts(vs)?;
                self.instant_source(metric, matchers, shift)
            }
            Expr::MatrixSelector(ms) => {
                let (metric, matchers, shift) = vs_parts(&ms.vs)?;
                Ok(self.selector(metric, matchers, shift, ms.range, TimeRangeKind::Range))
            }
            // Scalar-typed, dispatched above; kept for exhaustiveness. String
            // literals only appear as function args (`label_replace`, …), so a
            // bare one is rejected (issue ProjectASAP/ASAPPlanner#35).
            Expr::NumberLiteral(_) => unreachable!("scalar handled above"),
            Expr::StringLiteral(_) => Err(LoweringError::UnsupportedFeature(
                "bare string literal".into(),
            )),
            Expr::Extension(_) => Err(LoweringError::UnsupportedFeature(
                "extension expression".into(),
            )),
        }
    }

    /// Lower a scalar-typed PromQL expression to a scalar expression. A constant
    /// sub-expression folds to one `Literal` (as `num_expr` always did); anything
    /// else keeps its structure: `-time()` → `Negative`, `time() - 1` →
    /// `Arithmetic`, `scalar(v)` → `PromqlScalarFromVector`, and a `bool`
    /// comparison → `Case(Compare → 1, else 0)` (PromQL yields `0`/`1`).
    fn lower_scalar(&self, expr: &Expr) -> Result<Scalar> {
        if let Ok(v) = num_expr(expr) {
            return Ok(Scalar::Literal(ScalarValue::Float64(v)));
        }
        match expr {
            Expr::Paren(p) => self.lower_scalar(&p.expr),
            Expr::Unary(u) => Ok(Scalar::Negative {
                expr: Box::new(self.lower_scalar(&u.expr)?),
                semantics: PROMQL,
            }),
            Expr::Binary(bin) => self.lower_scalar_binary(bin),
            Expr::Call(call) => match call.func.name {
                "time" => Ok(Scalar::EvalTimestamp),
                "pi" => Ok(Scalar::Literal(ScalarValue::Float64(std::f64::consts::PI))),
                "scalar" => Ok(Scalar::PromqlScalarFromVector(Rc::new(
                    self.walk(arg(call, 0)?)?,
                ))),
                // `min_of`/`max_of` fold only over constants (ProjectASAP/ASAPPlanner#89); the fold above
                // failed, so surface its error for the non-constant argument.
                name if is_scalar_reducer_fn(name) => Err(num_expr(expr).unwrap_err()),
                other => Err(LoweringError::UnsupportedFunction(other.to_string())),
            },
            other => Err(LoweringError::UnsupportedFeature(format!(
                "scalar expression `{other}`"
            ))),
        }
    }

    /// `<scalar> op <scalar>`: arithmetic is an `Arithmetic` expression; a
    /// comparison needs the `bool` modifier (PromQL has no scalar filter) and
    /// becomes `Case(Compare → 1.0, else 0.0)`. The parser already rejects both a
    /// bool-less scalar comparison and a scalar set op; both are re-checked here.
    fn lower_scalar_binary(&self, bin: &BinaryExpr) -> Result<Scalar> {
        let left = Box::new(self.lower_scalar(&bin.lhs)?);
        let right = Box::new(self.lower_scalar(&bin.rhs)?);
        match binop(bin.op.id())? {
            BinaryOpKind::Arithmetic(op) => Ok(Scalar::Arithmetic {
                op,
                left,
                right,
                semantics: PROMQL,
            }),
            BinaryOpKind::Compare(op) | BinaryOpKind::CompareBool(op) => {
                if !bin.return_bool() {
                    return Err(LoweringError::InvalidParameter(
                        "a comparison between two scalars requires the `bool` modifier".into(),
                    ));
                }
                let compare = Scalar::Compare {
                    left,
                    op,
                    right,
                    semantics: PROMQL,
                };
                Ok(Scalar::Case {
                    operand: None,
                    branches: vec![(compare, Scalar::Literal(ScalarValue::Float64(1.0)))],
                    else_expr: Some(Box::new(Scalar::Literal(ScalarValue::Float64(0.0)))),
                })
            }
            BinaryOpKind::Set(_) => Err(LoweringError::UnsupportedFeature(
                "set operator between two scalars".into(),
            )),
        }
    }

    /// Lower a bare function call (`rate(m[5m])`, `max_over_time(m[5m])`, …).
    ///
    /// The common case routes through the flat `lower_inner_call` template. The one
    /// exception is a `*_over_time`/`quantile_over_time` function applied to a
    /// **sub-query** (`max_over_time(rate(m[5m])[1h:])`): its argument is a
    /// `PromQLSubquery`, not a matrix selector, so the flat template's
    /// `extract_matrix` can't accept it. Lower the sub-query recursively and reduce
    /// it per series (issue ProjectASAP/ASAPPlanner#27).
    fn walk_call(&self, call: &Call) -> Result<Unresolved> {
        if let Some(dag) = self.range_fn_over_subquery(call)? {
            return Ok(dag);
        }
        self.build(self.lower_inner_call(call)?, vec![], Outer::None)
    }

    /// A range-vector function applied to a **sub-query** — `f(<inst>[range:res])`.
    ///
    /// Covers the whole range-vector family: the `*_over_time` reducers,
    /// `rate`/`irate`/`increase`, and the counter-derivatives
    /// (`changes`/`delta`/`idelta`/`deriv`/`resets`/`predict_linear`/
    /// `double_exponential_smoothing`). Each lowers to a per-series `Aggregate{[f]}`
    /// directly over the `PromqlSubquery` — the sub-query is the range context, so
    /// there is no separate `Window`/`TimeRange` (this walk treats the `PromqlSubquery`
    /// node itself as the range marker). Returns `None` when `call` isn't a range
    /// function or its argument isn't a sub-query, so the flat matrix-selector
    /// template still handles `f(m[w])` (issues ProjectASAP/ASAPPlanner#42, ProjectASAP/ASAPPlanner#55).
    fn range_fn_over_subquery(&self, call: &Call) -> Result<Option<Unresolved>> {
        let Some((intent, matrix_idx)) = self.range_fn(call)? else {
            return Ok(None);
        };
        let arg_expr = arg(call, matrix_idx)?;
        if !is_subquery(arg_expr) {
            return Ok(None);
        }
        Ok(Some(per_series_aggregate(
            vec![],
            intent,
            self.walk(arg_expr)?,
        )))
    }

    /// A range-vector function's per-series intent and the index of its matrix /
    /// sub-query argument, or `None` when `call` is not one. `quantile_over_time`
    /// reads φ from arg 0, so its matrix is arg 1; the rest take arg 0 plus
    /// trailing scalar params. The window is never part of the intent: it rides on
    /// the enclosing `TimeRange` (or is the sub-query's own range).
    fn range_fn(&self, call: &Call) -> Result<Option<(AggIntent<ColumnRef>, usize)>> {
        let at0 = |intent| Ok(Some((intent, 0)));
        match call.func.name {
            "rate" => at0(AggIntent::Rate),
            "irate" => at0(AggIntent::IRate),
            "increase" => at0(AggIntent::Increase),
            "quantile_over_time" => Ok(Some((
                AggIntent::Quantile {
                    col: None,
                    q: Slot::Value(num_arg(call, 0)?),
                },
                1,
            ))),
            "avg_over_time" => at0(AggIntent::Avg { col: None }),
            "min_over_time" => at0(AggIntent::Min { col: None }),
            "max_over_time" => at0(AggIntent::Max { col: None }),
            "sum_over_time" => at0(AggIntent::Sum { col: None }),
            "stddev_over_time" => at0(AggIntent::StdDev {
                col: None,
                population: true,
            }),
            "stdvar_over_time" => at0(AggIntent::Variance {
                col: None,
                population: true,
            }),
            "count_over_time" => at0(AggIntent::Count),
            "distinct_over_time" => at0(AggIntent::Cardinality { cols: vec![] }),
            "entropy_over_time" => at0(AggIntent::FrequencyEntropy { col: None }),
            "l2_over_time" => at0(AggIntent::FrequencyL2 { col: None }),
            // Counter-derivative range functions (issue ProjectASAP/ASAPPlanner#44). Each has its own
            // intent — `changes` (value-change count) and `resets` (counter-reset
            // count) are NOT sample counts, so they are not aliased to
            // `count_over_time`.
            "changes" => at0(AggIntent::Changes),
            "delta" => at0(AggIntent::Delta),
            "idelta" => at0(AggIntent::IDelta),
            "deriv" => at0(AggIntent::Deriv),
            "resets" => at0(AggIntent::Resets),
            "predict_linear" => at0(AggIntent::PredictLinear {
                seconds: num_arg(call, 1)?,
            }),
            "double_exponential_smoothing" => at0(AggIntent::DoubleExpSmoothing {
                smoothing: num_arg(call, 1)?,
                trend: num_arg(call, 2)?,
            }),
            // Additional range-vector reducers (issue ProjectASAP/ASAPPlanner#51) — same windowed
            // per-series shape as the `*_over_time` family above.
            "last_over_time" => at0(AggIntent::LastOverTime),
            "first_over_time" => at0(AggIntent::FirstOverTime),
            "mad_over_time" => at0(AggIntent::MadOverTime),
            "ts_of_min_over_time" => at0(AggIntent::TsOfMinOverTime),
            "ts_of_max_over_time" => at0(AggIntent::TsOfMaxOverTime),
            "ts_of_first_over_time" => at0(AggIntent::TsOfFirstOverTime),
            "ts_of_last_over_time" => at0(AggIntent::TsOfLastOverTime),
            _ => Ok(None),
        }
    }

    fn walk_aggregate(&self, agg: &AggregateExpr) -> Result<Unresolved> {
        let (keys, without) = resolve_group(agg)?;
        let outer = self.outer_kind(agg)?;

        // `topk`/`bottomk`/`limitk` with k < 1 return an empty vector in
        // Prometheus: an empty `Limit` over the argument.
        if matches!(
            outer,
            Outer::TopK { k: 0, .. }
                | Outer::Sample {
                    kind: SampleKind::LimitK(0)
                }
        ) {
            return Ok(Unresolved::Limit {
                n: Some(0),
                offset: 0,
                partition_by: GroupKeys::none(),
                child: Rc::new(self.walk(&agg.expr)?),
            });
        }

        // `topk without (l) (k, v)` ranks within each group of series that
        // agree on every label but `l`: an order-by-value ranking whose
        // `Sort`/`Limit` partition is that `without` grouping, never the
        // heavy-hitter `TopK` intent, which groups `by` keys only.
        if without {
            match outer {
                Outer::TopK { k, descending } => {
                    return Ok(ranked_by_value(
                        GroupKeys::without(keys),
                        k,
                        descending,
                        self.walk(&agg.expr)?,
                    ))
                }
                // `limitk`/`limit_ratio` (→ `PromqlSeriesSample`) would need a
                // `without` sample partition; reject rather than silently
                // lower them as a `by` grouping.
                Outer::Sample { .. } => {
                    return Err(LoweringError::UnsupportedFeature(
                        "`without(...)` is not supported on limitk/limit_ratio".into(),
                    ))
                }
                Outer::None | Outer::Reduce(_) => {}
            }
        }

        // Fast path — the argument is a bare selector or a single range-vector
        // function (`rate`/`increase`/`*_over_time`). `lower_inner` lowers it via the
        // flat selector/call template, which also recognises the heavy-hitter
        // `topk(k, count_over_time(...))` shape. This is the common two-level case
        // (`sum by (job) (rate(m[5m]))`).
        //
        // General nesting — the argument is itself a composite expression: another
        // aggregate (`max(sum by (job) (rate(m[5m])))`), a binary op, a sub-query, or
        // a function lowered elsewhere. Lower it recursively with the same `walk`
        // used at the top level, then wrap it in the outer aggregation (issue ProjectASAP/ASAPPlanner#27; a
        // negated argument `sum(-m)` lowers here too, ProjectASAP/ASAPPlanner#36). A genuinely unsupported
        // inner expression surfaces its own error rather than being mislowered.
        //
        // Either way, `mark_without` flips the resulting outer `Aggregate` to the
        // exclusion form when the modifier was `without(...)`.
        let built = match self.lower_inner(&agg.expr) {
            Ok(inner) => self.build(inner, keys, outer)?,
            Err(_) => self.build_over_sub_dag(outer, keys, self.walk(&agg.expr)?)?,
        };
        Ok(mark_without(built, without))
    }

    /// Map an `AggregateExpr`'s operator (`sum`/`avg`/`topk`/…) to the [`Outer`]
    /// shape, independent of what the argument is — so both the flat fast path and
    /// the general recursive path share one operator-dispatch.
    fn outer_kind(&self, agg: &AggregateExpr) -> Result<Outer> {
        let op = agg.op.id();

        Ok(if op == token::T_TOPK {
            Outer::TopK {
                k: count_param(agg)?,
                descending: true,
            }
        } else if op == token::T_BOTTOMK {
            Outer::TopK {
                k: count_param(agg)?,
                descending: false,
            }
        } else if op == token::T_COUNT {
            // Counts vector elements regardless of their sample values.
            Outer::Reduce(AggIntent::Count)
        } else if op == token::T_SUM {
            Outer::Reduce(AggIntent::Sum { col: None })
        } else if op == token::T_GROUP {
            // `group(v)` yields a constant 1 per group (presence), not a sum of
            // values — a distinct intent, never folded onto `Sum` (issue ProjectASAP/ASAPPlanner#49).
            Outer::Reduce(AggIntent::Group)
        } else if op == token::T_COUNT_VALUES {
            // `count_values("l", v)` groups by sample value and counts, emitting the
            // value as a new label `l` (the string parameter) — issue ProjectASAP/ASAPPlanner#49.
            Outer::Reduce(AggIntent::CountValues {
                label: str_param(agg)?,
            })
        } else if op == token::T_LIMITK {
            // `limitk(k, v)` — up to k series per group (issue ProjectASAP/ASAPPlanner#86).
            Outer::Sample {
                kind: SampleKind::LimitK(count_param(agg)? as usize),
            }
        } else if op == token::T_LIMIT_RATIO {
            // `limit_ratio(r, v)` — an r-fraction of series per group (issue ProjectASAP/ASAPPlanner#86).
            Outer::Sample {
                kind: SampleKind::LimitRatio(ratio_param(agg)?),
            }
        } else if op == token::T_AVG {
            Outer::Reduce(AggIntent::Avg { col: None })
        } else if op == token::T_MIN {
            Outer::Reduce(AggIntent::Min { col: None })
        } else if op == token::T_MAX {
            Outer::Reduce(AggIntent::Max { col: None })
        } else if op == token::T_STDDEV {
            Outer::Reduce(AggIntent::StdDev {
                col: None,
                population: true,
            })
        } else if op == token::T_STDVAR {
            Outer::Reduce(AggIntent::Variance {
                col: None,
                population: true,
            })
        } else if op == token::T_QUANTILE {
            Outer::Reduce(AggIntent::Quantile {
                col: None,
                q: Slot::Value(num_param(agg)?),
            })
        } else {
            return Err(LoweringError::UnsupportedAggregateOp(format!(
                "aggregate token {op}"
            )));
        })
    }

    /// Wrap an already-lowered Unresolved sub-DAG in the outer aggregation. This is the
    /// general-nesting counterpart to [`build`]: where `build` assembles the
    /// two-level shape from a flat [`Inner`], this composes the outer operator over
    /// an arbitrary child (`max(sum by (job) (…))`, `sum(a + b)`, …).
    ///
    /// A heavy-hitter `TopK` is only recognised on the flat `count_over_time` shape
    /// (handled in `build`); over a general sub-DAG, `topk`/`bottomk` is a generic
    /// order-by-value + limit — the same `Sort{partition_by} → Limit` pair `build`
    /// emits for any non-heavy-hitter ranking.
    fn build_over_sub_dag(
        &self,
        outer: Outer,
        keys: Vec<ColumnRef>,
        child: Unresolved,
    ) -> Result<Unresolved> {
        Ok(match outer {
            // `walk_aggregate` always passes a real aggregator; `None` can't occur.
            Outer::None => child,
            Outer::Reduce(intent) => outer_aggregate(keys, intent, child),
            Outer::Sample { kind } => Unresolved::PromqlSeriesSample {
                by: keys.into(),
                kind,
                child: Rc::new(child),
            },
            Outer::TopK { k, descending } => {
                // A sum of per-series counter values, or of per-series sums or
                // counts of raw data samples (`sum by (G) (sum_over_time(m[W]))`): a
                // weighted ranking of the groups.
                let weighted_group_ranking = matches!(
                    &child,
                    Unresolved::Aggregate {
                        measures,
                        child: sum_child,
                        ..
                    } if matches!(measures.as_slice(), [AggIntent::Sum { .. }])
                        && matches!(sum_child.as_ref(), Unresolved::Aggregate { measures, reduction, .. }
                            if matches!(
                                measures.as_slice(),
                                [AggIntent::Rate | AggIntent::Increase | AggIntent::IRate]
                            ) || (matches!(reduction, Reduction::PerEntity)
                                && matches!(
                                    measures.as_slice(),
                                    [AggIntent::Sum { .. } | AggIntent::Count]
                                )))
                );
                let direct_counter_ranking = matches!(&child, Unresolved::Aggregate {
                    measures, reduction: Reduction::PerEntity, ..
                } if matches!(
                    measures.as_slice(),
                    [AggIntent::Rate | AggIntent::Increase | AggIntent::IRate]
                ));
                if descending && (weighted_group_ranking || direct_counter_ranking) {
                    return Ok(outer_aggregate(
                        keys,
                        AggIntent::TopK {
                            k: Slot::Value(k as usize),
                        },
                        child,
                    ));
                }
                ranked_by_value(keys.into(), k, descending, child)
            }
        })
    }

    /// The `histogram_*` function family (issues ProjectASAP/ASAPPlanner#43, histogram_quantile).
    ///
    /// `histogram_quantile(φ, <expr>)` lowers `<expr>` in full — preserving any
    /// `sum by (le)` / `rate` structure inside it — under
    /// [`classic_histogram_quantile`]; its input's declared type was checked
    /// before the walk ([`check_histogram_quantile_input`]).
    /// The native-histogram accessors (`histogram_count`/`sum`/`avg`/`stddev`/
    /// `stdvar`) and `histogram_fraction` (native or classic buckets) are rejected.
    fn walk_histogram(&self, call: &Call) -> Result<Unresolved> {
        if call.func.name == "histogram_quantiles" {
            return self.walk_histogram_quantiles(call);
        }
        if call.func.name == "histogram_quantile" {
            let phi = num_arg(call, 0)?;
            return Ok(classic_histogram_quantile(
                phi,
                "",
                self.walk(arg(call, 1)?)?,
            ));
        }
        if call.func.name == "histogram_fraction" {
            return Err(LoweringError::UnsupportedFeature(
                "histogram_fraction is not lowered, over native histograms or classic `_bucket` series"
                    .into(),
            ));
        }
        Err(LoweringError::UnsupportedFeature(
            NATIVE_HISTOGRAM_UNSUPPORTED.into(),
        ))
    }

    /// `histogram_quantiles(v, "label", φ₀, φ₁, …)` — the experimental multi-quantile
    /// form (issue ProjectASAP/ASAPPlanner#109). It is `histogram_quantile(φᵢ, v)` fanned out over the
    /// quantiles, each branch's output series tagged with `label = φᵢ`.
    ///
    /// Lowers to a `Concat` of one `PromqlRelabel`-wrapped classic-bucket quantile
    /// branch per φ, sharing `histogram_quantile`'s input check
    /// ([`check_histogram_quantile_input`]), so the two functions cannot diverge.
    ///
    /// The vector argument is lowered once per branch, duplicating the sub-DAG —
    /// a future workload-level reuse pass could hoist it back into a single
    /// producer.
    ///
    /// Each branch aliases its value column to `value` rather than taking the
    /// intent-keyed name (`quantile_0_5`, `quantile_0_9`, …). `Concat` derives its
    /// schema from the first child, so branches that disagree on a column *name*
    /// would make the merged schema silently misdescribe every branch but one. The
    /// quantile is carried by the `label` column, which is exactly where Prometheus
    /// puts it.
    fn walk_histogram_quantiles(&self, call: &Call) -> Result<Unresolved> {
        let vec_expr = arg(call, 0)?;
        let label = str_arg(call, 1)?;
        if call.args.args.len() < 3 {
            return Err(LoweringError::MissingArgument(
                "histogram_quantiles(v, label, φ…) needs at least one quantile".into(),
            ));
        }
        let branches = (2..call.args.args.len())
            .map(|i| {
                let phi = num_arg(call, i)?;
                let child = self.walk(vec_expr)?;
                // Each branch aliases its value column to "value" (not the
                // intent-keyed default) so `Concat` — which derives its schema
                // from the first branch — doesn't silently misdescribe the rest.
                Ok(Unresolved::PromqlRelabel {
                    dst: label.clone(),
                    value: Scalar::Literal(ScalarValue::Utf8(open_metrics_float(phi))),
                    child: Rc::new(classic_histogram_quantile(phi, "value", child)),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // `Concat` claims no unique key, although each branch's φ would make
        // `(φ, key)` one; see `docs/design/planner/decisions/concat-unique-keys.md`.
        Ok(Unresolved::concat(branches))
    }

    /// `timestamp(<selector>)` → `Aggregate{[TimeFn(Timestamp)]}`; `timestamp` of
    /// any other expression → `PromqlMap{EvalTimestamp}`. The calendar accessors →
    /// `PromqlMap` over the argument vector, or over
    /// `PromqlVectorFromScalar(EvalTimestamp)` for the no-argument forms (`hour()`,
    /// `day_of_week()`, …). Issue ProjectASAP/ASAPPlanner#46.
    fn walk_time(&self, call: &Call) -> Result<Unresolved> {
        // timestamp() reads the selected sample's timestamp only for a plain
        // (parenthesised) vector selector; any other argument yields new samples
        // stamped at the evaluation time, as in Prometheus.
        if call.func.name == "timestamp" {
            let mut v = arg(call, 0)?;
            while let Expr::Paren(p) = v {
                v = &p.expr;
            }
            if !matches!(v, Expr::VectorSelector(_)) {
                return Ok(Unresolved::PromqlMap {
                    child: Rc::new(self.walk(v)?),
                    sample: Scalar::EvalTimestamp,
                    drop_metric_name: true,
                });
            }
            return Ok(outer_aggregate(
                vec![],
                AggIntent::TimeFn(TimeFunc::Timestamp),
                self.walk(v)?,
            ));
        }
        let child = if call.args.args.is_empty() {
            Unresolved::PromqlVectorFromScalar(Scalar::EvalTimestamp)
        } else {
            self.walk(arg(call, 0)?)?
        };
        Ok(Unresolved::PromqlMap {
            child: Rc::new(child),
            sample: Scalar::FunctionCall {
                name: format!("promql_{}", call.func.name),
                args: vec![Scalar::Column(ColumnRef::SampleValue)],
            },
            drop_metric_name: true,
        })
    }

    /// `absent(v)` / `absent_over_time(m[w])` / `present_over_time(m[w])` — lowered
    /// to an `Aggregate{[Absent/…]}` over the (instant or range) argument (issue
    /// ProjectASAP/ASAPPlanner#47). `absent` reduces across every series of `v` to at most one sample
    /// (no grouping keys), carrying the labels it synthesizes
    /// ([`absent_labels`]).
    fn walk_presence(&self, call: &Call) -> Result<Unresolved> {
        let func = match call.func.name {
            "absent" => AggIntent::Absent {
                labels: absent_labels(arg(call, 0)?),
            },
            "absent_over_time" => AggIntent::AbsentOverTime,
            "present_over_time" => AggIntent::PresentOverTime,
            other => return Err(LoweringError::UnsupportedFunction(other.to_string())),
        };
        // arg 0 is the instant vector (`absent`) or range vector (`*_over_time`);
        // `walk` produces a `Window` for the matrix-selector forms.
        Ok(outer_aggregate(vec![], func, self.walk(arg(call, 0)?)?))
    }

    /// `vector(s)` — promote a scalar to a label-less instant vector carrying the
    /// scalar expression `s` (issue ProjectASAP/ASAPPlanner#48).
    fn walk_typeconv(&self, call: &Call) -> Result<Unresolved> {
        Ok(Unresolved::PromqlVectorFromScalar(
            self.lower_scalar(arg(call, 0)?)?,
        ))
    }

    /// `sort`/`sort_desc(v)` reorder an instant vector by sample value;
    /// `sort_by_label`/`sort_by_label_desc(v, "l"…)` reorder by label values. All
    /// lower to a bare `Sort` (no `Limit`) over the vector argument — a faithful,
    /// row-preserving reordering (issue ProjectASAP/ASAPPlanner#51).
    fn walk_sort(&self, call: &Call) -> Result<Unresolved> {
        let child = Rc::new(self.walk(arg(call, 0)?)?);
        let (by_value, ascending) = match call.func.name {
            "sort" => (true, true),
            "sort_desc" => (true, false),
            "sort_by_label" => (false, true),
            "sort_by_label_desc" => (false, false),
            other => return Err(LoweringError::UnsupportedFunction(other.to_string())),
        };
        let sort_key = |expr| UnresolvedSortKey {
            expr,
            ascending,
            nulls_first: false,
        };
        let keys = if by_value {
            vec![sort_key(Scalar::Column(ColumnRef::SampleValue))]
        } else {
            // `sort_by_label(v, "l1", "l2", …)` — one key per label arg, in order.
            if call.args.args.len() < 2 {
                return Err(LoweringError::MissingArgument(
                    "sort_by_label needs at least one label".into(),
                ));
            }
            (1..call.args.args.len())
                .map(|i| {
                    Ok(sort_key(Scalar::Column(ColumnRef::Named(str_arg(
                        call, i,
                    )?))))
                })
                .collect::<Result<Vec<_>>>()?
        };
        Ok(Unresolved::Sort {
            keys,
            partition_by: GroupKeys::none(),
            child,
        })
    }

    /// `info(v, [selector])` — a label-enrichment join. Lowers the input vector and
    /// wraps it in an `PromqlInfoEnrich` carrying the (optional) data-label selector's
    /// matchers; the actual join against the info metric — on shared identifying
    /// labels — is resolved during post-ASAP binding (issue ProjectASAP/ASAPPlanner#84).
    fn walk_info(&self, call: &Call) -> Result<Unresolved> {
        let child = Rc::new(self.walk(arg(call, 0)?)?);
        let selector = match call.args.args.get(1) {
            Some(sel) => info_selector(sel)?,
            None => Vec::new(), // default: enrich from `target_info`
        };
        Ok(Unresolved::PromqlInfoEnrich { selector, child })
    }

    /// `label_replace(v, dst, replacement, src, regex)` /
    /// `label_join(v, dst, sep, src…)` — per-series label rewrites. Both lower to a
    /// `PromqlRelabel` over the fully-lowered vector argument, differing only in the
    /// expression that computes the destination label: `label_replace` a regex
    /// capture-expansion, `label_join` a separator-joined concatenation. Sample
    /// values are untouched; the regex-match-or-passthrough and capture-expansion
    /// are post-ASAP/runtime concerns (issue ProjectASAP/ASAPPlanner#50).
    fn walk_label(&self, call: &Call) -> Result<Unresolved> {
        let child = Rc::new(self.walk(arg(call, 0)?)?);
        match call.func.name {
            "label_replace" => {
                let dst = str_arg(call, 1)?;
                let replacement = str_arg(call, 2)?;
                let src = str_arg(call, 3)?;
                let regex = str_arg(call, 4)?;
                let value = Scalar::FunctionCall {
                    name: "label_replace".into(),
                    args: vec![
                        Scalar::Column(ColumnRef::Named(src)),
                        Scalar::Literal(ScalarValue::Utf8(regex)),
                        Scalar::Literal(ScalarValue::Utf8(replacement)),
                    ],
                };
                Ok(Unresolved::PromqlRelabel { dst, value, child })
            }
            "label_join" => {
                // label_join(v, dst, sep, src_1, …, src_n). With no source labels
                // the joined value is empty, which removes `dst` (Prometheus).
                let dst = str_arg(call, 1)?;
                let sep = str_arg(call, 2)?;
                let mut args = vec![Scalar::Literal(ScalarValue::Utf8(sep))];
                for i in 3..call.args.args.len() {
                    args.push(Scalar::Column(ColumnRef::Named(str_arg(call, i)?)));
                }
                let value = Scalar::FunctionCall {
                    name: "label_join".into(),
                    args,
                };
                Ok(Unresolved::PromqlRelabel { dst, value, child })
            }
            other => Err(LoweringError::UnsupportedFunction(other.to_string())),
        }
    }

    /// A math / trig function — a per-series element-wise value transform, lowered
    /// to a typed scalar projection over the instant-vector argument.
    /// `pi()` is scalar-typed and lowers in `lower_scalar` (issue ProjectASAP/ASAPPlanner#45).
    fn walk_math(&self, call: &Call) -> Result<Unresolved> {
        let mut args = vec![Scalar::Column(ColumnRef::SampleValue)];
        for index in 1..call.args.args.len() {
            args.push(self.lower_scalar(arg(call, index)?)?);
        }
        if call.func.name == "round" && args.len() == 1 {
            args.push(Scalar::Literal(ScalarValue::Float64(1.0)));
        }
        let mut child = self.walk(arg(call, 0)?)?;
        if call.func.name == "clamp" {
            child = clamp_bounds_filter(&args[1], &args[2], child);
        }
        Ok(Unresolved::PromqlMap {
            child: Rc::new(child),
            sample: Scalar::FunctionCall {
                name: format!("promql_{}", call.func.name),
                args,
            },
            drop_metric_name: true,
        })
    }

    /// A binary op with at least one vector operand (a scalar/scalar op is
    /// scalar-typed and never reaches here). A scalar side lowers to a
    /// scalar expression; mixed operations resolve to Project or Filter.
    fn walk_binary(&self, bin: &BinaryExpr) -> Result<Unresolved> {
        let op = binop(bin.op.id())?;
        let scalar_left = bin.lhs.value_type() == ValueType::Scalar;
        if scalar_left || bin.rhs.value_type() == ValueType::Scalar {
            let (scalar, vector) = if scalar_left {
                (&bin.lhs, &bin.rhs)
            } else {
                (&bin.rhs, &bin.lhs)
            };
            return Ok(Unresolved::PromqlScalarOp {
                child: Rc::new(self.walk(vector)?),
                scalar: self.lower_scalar(scalar)?,
                op,
                scalar_left,
                return_bool: bin.return_bool(),
            });
        }
        let lhs = self.walk(&bin.lhs)?;
        let rhs = self.walk(&bin.rhs)?;
        // `VectorMatch` has no fill field; dropping fill would change which series
        // are emitted and their values, so the query must fall back to exact
        // execution instead.
        if let Some(m) = &bin.modifier {
            if m.fill_values.lhs.is_some() || m.fill_values.rhs.is_some() {
                return Err(LoweringError::UnsupportedFeature(format!(
                    "`fill` vector-matching modifier: `{bin}`"
                )));
            }
        }
        let vector_match = bin.modifier.as_ref().map(|m| {
            let (kind, labels) = match &m.matching {
                Some(LabelModifier::Include(ls)) => (VectorMatchKind::On, ls.labels.clone()),
                Some(LabelModifier::Exclude(ls)) => (VectorMatchKind::Ignoring, ls.labels.clone()),
                // No explicit `on(…)`/`ignoring(…)` — the parser attaches a default
                // modifier to every set op (`and`/`or`/`unless`). The default is
                // "match on all shared labels", which is exactly `ignoring([])`
                // (ignore no labels). Representing it as `Ignoring([])` — not
                // `On([])` — keeps it distinct from an explicit `on()` (match on the
                // empty label set) while making it correctly equal to an explicit
                // `ignoring()` (issue ProjectASAP/ASAPPlanner#68).
                None => (VectorMatchKind::Ignoring, vec![]),
            };
            let grouping = match &m.card {
                VectorMatchCardinality::ManyToOne(ls) => Some(VectorGrouping {
                    side: GroupSide::Left,
                    labels: ls.labels.clone(),
                }),
                VectorMatchCardinality::OneToMany(ls) => Some(VectorGrouping {
                    side: GroupSide::Right,
                    labels: ls.labels.clone(),
                }),
                _ => None,
            };
            VectorMatch {
                kind,
                labels,
                grouping,
            }
        });
        Ok(Unresolved::vector_binary(
            op,
            vector_match,
            bin.return_bool(),
            lhs,
            rhs,
        ))
    }

    fn lower_inner(&self, expr: &Expr) -> Result<Inner> {
        match expr {
            Expr::VectorSelector(vs) => {
                let (metric, matchers, shift) = vs_parts(vs)?;
                Ok(Inner {
                    metric,
                    matchers,
                    window: None,
                    func: None,
                    shift,
                })
            }
            Expr::MatrixSelector(ms) => {
                let (metric, matchers, shift) = vs_parts(&ms.vs)?;
                Ok(Inner {
                    metric,
                    matchers,
                    window: Some(ms.range),
                    func: None,
                    shift,
                })
            }
            Expr::Paren(p) => self.lower_inner(&p.expr),
            Expr::Call(call) => self.lower_inner_call(call),
            other => Err(LoweringError::UnsupportedFeature(format!(
                "aggregate argument: `{other}`"
            ))),
        }
    }

    fn lower_inner_call(&self, call: &Call) -> Result<Inner> {
        let Some((intent, matrix_idx)) = self.range_fn(call)? else {
            return Err(LoweringError::UnsupportedFunction(
                call.func.name.to_string(),
            ));
        };
        let (metric, matchers, window, shift) = extract_matrix(arg(call, matrix_idx)?)?;
        Ok(Inner {
            metric,
            matchers,
            window: Some(window),
            func: Some(intent),
            shift,
        })
    }

    /// Assemble the Layer-2 DAG from a lowered inner vector, the resolved group
    /// keys, and the enclosing aggregator shape.
    fn build(&self, mut inner: Inner, keys: Vec<ColumnRef>, outer: Outer) -> Result<Unresolved> {
        let func = inner.func.take();
        match outer {
            Outer::None => match func {
                None => self.instant_source(inner.metric, inner.matchers, inner.shift),
                Some(intent) => self.windowed_aggregate(inner, keys, intent),
            },
            // An OUTER aggregation operator (`sum`/`avg`/…/`count`) over an inner
            // range-vector function (`rate`/`increase`/`*_over_time`) is a
            // two-level reduction: the inner func runs per series, the outer op
            // then aggregates across series. Collapsing them into one aggregate
            // silently drops a level — e.g. `sum(rate(m[w]))` must keep the `sum`.
            Outer::Reduce(intent) => Ok(match func {
                None => self.windowed_aggregate(inner, keys, intent)?,
                Some(inner_i) => {
                    let inner_agg = self.windowed_aggregate(inner, vec![], inner_i)?;
                    outer_aggregate(keys, intent, inner_agg)
                }
            }),
            Outer::Sample { kind } => {
                // Series sampling selects whole series unchanged — like generic
                // `topk`, a range-vector argument reduces per series first (label-
                // preserving), a bare selector is sampled directly; neither is
                // wrapped in a reducing aggregate (issue ProjectASAP/ASAPPlanner#86).
                let base = match func {
                    Some(intent) => self.windowed_aggregate(inner, vec![], intent)?,
                    None => self.instant_source(inner.metric, inner.matchers, inner.shift)?,
                };
                Ok(Unresolved::PromqlSeriesSample {
                    by: keys.into(),
                    kind,
                    child: Rc::new(base),
                })
            }
            Outer::TopK { k, descending } => {
                // Preserve the counter-value ranking intent. Physical candidates
                // may rebuild a heap over finalized rates or use exact Sort/Limit;
                // neither is allowed to sum raw counter samples as ranking weights.
                let counter_ranking = descending
                    && matches!(
                        func,
                        Some(AggIntent::Rate | AggIntent::Increase | AggIntent::IRate)
                    );
                // Heavy-hitter only when ranking by an additive measure (`count`
                // or `sum`): that is a
                // first-class aggregate intent → `TopK`. Any other ranking (topk
                // over avg/quantile, a bare selector's raw value, all bottomk)
                // is a generic order-by-value + limit and stays as the `Sort + Limit`
                // operator pair. The descending-plus-measure rule is shared with the
                // canonicalize-pass promotion so the two cannot drift (issue ProjectASAP/ASAPPlanner#38).
                let measure = match func {
                    Some(AggIntent::Count) => topk::Ranking::Frequency,
                    Some(AggIntent::Sum { .. }) => topk::Ranking::WeightedSum,
                    _ => topk::Ranking::NonAdditive,
                };
                // The base over which we rank. A range-vector-function argument
                // (`topk(k, rate(m[5m]))`) reduces *per series* first — that is
                // label-preserving, so the `by (host)` partition labels survive.
                // A **bare instant selector** (`topk(k, m)`) ranks its own
                // samples directly: it must NOT be wrapped in a reducing
                // aggregate. Defaulting it to `Sum` was both semantically wrong
                // (PromQL `topk` ranks the raw data samples, it does not sum them) and
                // destructive — the cross-series `Sum` collapses every label,
                // including the `by (…)` partition keys, so they no longer
                // resolve (issue ProjectASAP/ASAPPlanner#30). Keep the selector label-preserving so
                // `Sort.partition_by` can rank within each group (issue ProjectASAP/ASAPPlanner#12).
                let base = match func {
                    Some(intent) => self.windowed_aggregate(inner, vec![], intent)?,
                    None => self.instant_source(inner.metric, inner.matchers, inner.shift)?,
                };
                if counter_ranking || measure.is_supported(descending) {
                    // Preserve the ranked aggregate intent in the canonical DAG so the
                    // intent algebra is explicit about what is being computed.
                    // Post-ASAP binding may fuse the Count and TopK into a
                    // single-pass heavy-hitter sketch (SpaceSaving /
                    // CMS-with-heap), but that is a cost-model decision, not a
                    // canonical-IR concern.
                    return Ok(Unresolved::Aggregate {
                        // A ranking always reduces (a `by`-empty TopK ranks the
                        // whole input into one ordering, never per-entity).
                        reduction: Reduction::Reduce(keys.into()),
                        measures: vec![AggIntent::TopK {
                            k: Slot::Value(k as usize),
                        }],
                        // One empty name per measure keeps the intent-keyed
                        // default (`topk_{k}`), as in `outer_aggregate`.
                        output_names: vec![String::new()],
                        filters: vec![],
                        having: None,
                        child: Rc::new(base),
                    });
                }
                Ok(ranked_by_value(keys.into(), k, descending, base))
            }
        }
    }

    /// `Aggregate{reduction, [intent]}` over `[TimeRange{w}] → Scan`. Always wraps
    /// in `TimeRange` when there's a window — including for `Rate`/`Increase`,
    /// whose window rides on `inner.window` too (set redundantly alongside the
    /// intent itself): canonical `AggIntent::Rate`/`Increase` carry no window
    /// field of their own, unlike the old Unresolved `AggFunc::Rate{window}` — "the range
    /// is on the enclosing `TimeRange` node" is now true unconditionally, so
    /// there's no more `skip_window` special case.
    fn windowed_aggregate(
        &self,
        inner: Inner,
        keys: Vec<ColumnRef>,
        intent: AggIntent<ColumnRef>,
    ) -> Result<Unresolved> {
        let child = match inner.window {
            Some(w) => self.selector(
                inner.metric,
                inner.matchers,
                inner.shift,
                w,
                TimeRangeKind::Range,
            ),
            None => self.instant_source(inner.metric, inner.matchers, inner.shift)?,
        };
        let reduction = reduction_for(&keys, inner.window.is_some() || intent.is_per_series());
        Ok(Unresolved::Aggregate {
            reduction,
            measures: vec![intent],
            // A single empty entry — never an override — so the resolver keeps
            // PromQL's intent-keyed output names ("sum", "quantile_0_99", …)
            // instead.
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: Rc::new(child),
        })
    }

    /// An instant selector: the latest sample per series within its metric's
    /// sample interval, so the lookback is an `Instant` `TimeRange`.
    fn instant_source(
        &self,
        metric: String,
        matchers: Vec<Scalar>,
        shift: TimeShift,
    ) -> Result<Unresolved> {
        let interval = self.sample_interval(&metric)?;
        Ok(self.selector(metric, matchers, shift, interval, TimeRangeKind::Instant))
    }

    /// A selector over `metric`: the `TimeRange` of `range` and `kind` over
    /// its filtered `Scan`, shifted by `shift` ([`Self::anchored`]).
    fn selector(
        &self,
        metric: String,
        matchers: Vec<Scalar>,
        shift: TimeShift,
        range: Duration,
        kind: TimeRangeKind,
    ) -> Unresolved {
        self.anchored(shift, |shift| Unresolved::TimeRange {
            range,
            kind,
            child: Rc::new(filtered_source(metric, matchers, shift)),
        })
    }

    /// The subtree `lower` builds with `shift`, its `@ start()` / `@ end()`
    /// lifted above it: `lower` gets `shift` without them (only the offset
    /// and an `@ <ts>` stay in the subtree), and a `TimeShift { at: End }`
    /// reads its result. The subtree is then the group of the same
    /// expression without `@`, shared with any query over it; in a range
    /// query it runs once per request, and in an instant query at the
    /// evaluation time.
    ///
    /// `@ start()` is the request's end minus the query's span
    /// ([`Self::span_ms`]), so it is lowered as `@ end() offset <span>`,
    /// the span on the lifted shift (the user's own `offset` stays in the
    /// subtree). The shift then says what its anchor resolves to: two
    /// queries share it, and the nodes above it, only when their anchors
    /// resolve to the same time.
    ///
    /// Example: `sum_over_time(m[1m] @ start() offset 1m)` in a range
    /// query of span 180 s is `TimeShift { offset_ms: 180_000, at: End }`
    /// over `sum_over_time(m[1m] offset 1m)`; in an instant query the
    /// offset is 0, as for `@ end()`.
    fn anchored(
        &self,
        shift: TimeShift,
        lower: impl FnOnce(TimeShift) -> Unresolved,
    ) -> Unresolved {
        let anchor_offset_ms = match shift.at {
            Some(AtModifier::End) => 0,
            Some(AtModifier::Start) => self.span_ms,
            Some(AtModifier::Timestamp(_)) | None => return lower(shift),
        };
        Unresolved::TimeShift {
            shift: TimeShift {
                offset_ms: anchor_offset_ms,
                at: Some(AtModifier::End),
            },
            child: Rc::new(lower(TimeShift {
                offset_ms: shift.offset_ms,
                at: None,
            })),
        }
    }
}

/// The metric names `query`'s selectors read ([`crate::promql_metric_names`]).
pub(crate) fn metric_names(query: &str) -> Result<std::collections::BTreeSet<String>> {
    let ast = parser::parse(query).map_err(LoweringError::Parse)?;
    check_depth(&ast, MAX_DEPTH)?;
    let mut metrics = Vec::new();
    collect_metric_names(&ast, &mut metrics);
    Ok(metrics.into_iter().collect())
}

/// Each `rate`, `increase` or `irate` call in `query` with every metric its
/// argument reads ([`crate::metric_type_warnings`]).
pub(crate) fn counter_function_metrics(
    query: &str,
) -> Result<std::collections::BTreeSet<(&'static str, String)>> {
    let ast = parser::parse(query).map_err(LoweringError::Parse)?;
    check_depth(&ast, MAX_DEPTH)?;
    Ok(call_argument_metrics(&ast, &["rate", "increase", "irate"]))
}

/// Each `sum`, `avg`, `quantile`, `stddev` or `stdvar` aggregation in `query`
/// with every metric its argument reads ([`crate::metric_type_warnings`]):
/// the aggregations that compute a new value from their inputs' values.
pub(crate) fn value_aggregation_metrics(
    query: &str,
) -> Result<std::collections::BTreeSet<(&'static str, String)>> {
    fn collect(expr: &Expr, out: &mut std::collections::BTreeSet<(&'static str, String)>) {
        if let Expr::Aggregate(a) = expr {
            let op = a.op.id();
            let aggregation = [
                (token::T_SUM, "sum"),
                (token::T_AVG, "avg"),
                (token::T_QUANTILE, "quantile"),
                (token::T_STDDEV, "stddev"),
                (token::T_STDVAR, "stdvar"),
            ]
            .into_iter()
            .find_map(|(id, name)| (id == op).then_some(name));
            if let Some(aggregation) = aggregation {
                let mut metrics = Vec::new();
                collect_metric_names(&a.expr, &mut metrics);
                out.extend(metrics.into_iter().map(|m| (aggregation, m)));
            }
        }
        for child in children(expr) {
            collect(child, out);
        }
    }
    let ast = parser::parse(query).map_err(LoweringError::Parse)?;
    check_depth(&ast, MAX_DEPTH)?;
    let mut aggregations = std::collections::BTreeSet::new();
    collect(&ast, &mut aggregations);
    Ok(aggregations)
}

/// Each call in `expr` to one of `functions`, with every metric its
/// arguments read.
fn call_argument_metrics(
    expr: &Expr,
    functions: &[&'static str],
) -> std::collections::BTreeSet<(&'static str, String)> {
    fn collect(
        expr: &Expr,
        functions: &[&'static str],
        out: &mut std::collections::BTreeSet<(&'static str, String)>,
    ) {
        if let Expr::Call(c) = expr {
            if let Some(&function) = functions.iter().find(|&&f| f == c.func.name) {
                let mut metrics = Vec::new();
                collect_metric_names(expr, &mut metrics);
                out.extend(metrics.into_iter().map(|m| (function, m)));
            }
        }
        for child in children(expr) {
            collect(child, functions, out);
        }
    }
    let mut calls = std::collections::BTreeSet::new();
    collect(expr, functions, &mut calls);
    calls
}

const NATIVE_HISTOGRAM_UNSUPPORTED: &str = "native histogram samples have no IR representation";

/// Whether `histogram_quantile` (or `histogram_quantiles`) may read a metric
/// of declared type `metric_type`. Float samples, declared a classic
/// histogram or of any other or no declared type, are classic buckets, as
/// the PromQL spec reads them: interpolated per series group without `le`,
/// with series lacking `le` contributing nothing. A native histogram has no
/// IR type yet, and a Prometheus summary has no buckets. Every declared type
/// is decided here, so a later type (such as a collector-held ASAP summary)
/// is one more arm.
fn check_histogram_quantile_input(metric_type: Option<PrometheusMetricType>) -> Result<()> {
    match metric_type {
        None
        | Some(
            PrometheusMetricType::Histogram
            | PrometheusMetricType::Counter
            | PrometheusMetricType::Gauge,
        ) => Ok(()),
        Some(PrometheusMetricType::NativeHistogram) => Err(LoweringError::UnsupportedFeature(
            NATIVE_HISTOGRAM_UNSUPPORTED.into(),
        )),
        Some(PrometheusMetricType::Summary) => Err(LoweringError::UnsupportedFeature(
            "histogram_quantile over a Prometheus summary, which has no buckets: \
             read its quantile series instead"
                .into(),
        )),
    }
}

/// Bounded depth check over the parser AST: errors once nesting would exceed
/// `budget` frames, descending into every child expression.
fn check_depth(expr: &Expr, budget: usize) -> Result<()> {
    let Some(budget) = budget.checked_sub(1) else {
        return Err(LoweringError::UnsupportedFeature(format!(
            "query nesting exceeds the {MAX_DEPTH}-level limit"
        )));
    };
    for child in children(expr) {
        check_depth(child, budget)?;
    }
    if let Expr::Aggregate(a) = expr {
        if let Some(p) = &a.param {
            check_depth(p, budget)?;
        }
    }
    Ok(())
}

/// The sub-expressions of `expr`, in source order. An aggregate's parameter
/// (`k`, `φ`, a label) is not included: callers that need it read it directly.
fn children(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Aggregate(a) => vec![&a.expr],
        Expr::Unary(u) => vec![&u.expr],
        Expr::Paren(p) => vec![&p.expr],
        Expr::Subquery(s) => vec![&s.expr],
        Expr::Binary(b) => vec![&b.lhs, &b.rhs],
        Expr::Call(c) => c.args.args.iter().map(|a| a.as_ref()).collect(),
        Expr::MatrixSelector(_)
        | Expr::VectorSelector(_)
        | Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::Extension(_) => vec![],
    }
}

/// A (parenthesised) PromQL sub-query — `<inst>[range:res]`.
fn is_subquery(expr: &Expr) -> bool {
    subquery_range(expr).is_some()
}

/// The `range` of a (parenthesised) sub-query argument, if it is one.
fn subquery_range(expr: &Expr) -> Option<Duration> {
    match expr {
        Expr::Subquery(sq) => Some(sq.range),
        Expr::Paren(p) => subquery_range(&p.expr),
        _ => None,
    }
}

/// Flip the outer `Aggregate` produced for a `without(...)` grouping into the
/// exclusion form. The reducing-aggregation `build` paths place that aggregate
/// at the root; `walk_aggregate` has already rejected the non-aggregate outers
/// (topk/bottomk/limitk/limit_ratio), so a `without` grouping always has an
/// `Aggregate` here (issue ProjectASAP/ASAPPlanner#39). A no-op when the modifier was `by`.
///
/// `reduction_for` (used by [`windowed_aggregate`]/[`outer_aggregate`] to
/// build this node) decides `PerEntity` vs `Reduce(by)` *without* knowing
/// about `without` yet — it only ever sees `by`-mode keys, since `without`'s
/// excluded-labels list is applied here, after the fact. Whether
/// `reduction_for` picked `PerEntity` (only possible when `keys` was empty)
/// or `Reduce(by)`, the correct answer under `without(...)` is always
/// `Reduce(without(keys))`: a `without` grouping is never label-preserving —
/// per-entity requires `!by.is_without()` — so this both re-tags an existing
/// `Reduce` and upgrades a wrongly-early `PerEntity` guess, uniformly.
fn mark_without(dag: Unresolved, without: bool) -> Unresolved {
    if !without {
        return dag;
    }
    match dag {
        Unresolved::Aggregate {
            reduction,
            measures,
            output_names,
            filters,
            having,
            child,
        } => {
            let keys = match reduction {
                Reduction::Reduce(by) => by.keys().to_vec(),
                Reduction::PerEntity => vec![],
            };
            Unresolved::Aggregate {
                reduction: Reduction::Reduce(GroupKeys::without(keys)),
                measures,
                output_names,
                filters,
                having,
                child,
            }
        }
        other => other,
    }
}

/// Generic `topk`/`bottomk`: `Limit{k, partition_by} → Sort{value,
/// partition_by}` over `child` — an order-by-value ranking, not a
/// heavy-hitter intent. Both carry the partition: `topk by (job)` keeps `k`
/// series per `job`, `topk without (instance)` per set of other labels.
fn ranked_by_value(
    partition_by: GroupKeys<ColumnRef>,
    k: u64,
    descending: bool,
    child: Unresolved,
) -> Unresolved {
    let sorted = Unresolved::Sort {
        keys: vec![UnresolvedSortKey {
            expr: Scalar::Column(ColumnRef::SampleValue),
            ascending: !descending,
            nulls_first: false,
        }],
        partition_by: partition_by.clone(),
        child: Rc::new(child),
    };
    Unresolved::Limit {
        n: Some(k as usize),
        offset: 0,
        partition_by,
        child: Rc::new(sorted),
    }
}

/// Classic-bucket `histogram_quantile(φ, child)`. One histogram is the set of
/// series that differ only in `le`, so the aggregate groups `without (le)`.
/// That grouping also seeds `le` into a usage-derived source schema, even
/// when no matcher names it. An empty `output_name` keeps the intent-keyed name.
fn classic_histogram_quantile(q: f64, output_name: &str, child: Unresolved) -> Unresolved {
    let le = ColumnRef::Named("le".into());
    Unresolved::Aggregate {
        reduction: Reduction::Reduce(GroupKeys::without(vec![le.clone()])),
        measures: vec![AggIntent::HistogramQuantile { q, le }],
        output_names: vec![output_name.into()],
        filters: vec![],
        having: None,
        child: Rc::new(child),
    }
}

/// Prometheus's `labels.FormatOpenMetricsFloat` — how `histogram_quantiles`
/// renders each φ into its label value. Go's `%g` shortest round-trip, switching
/// to exponent form outside `[1e-4, 1e21)`, with `.0` appended when the result
/// would otherwise look like an integer.
fn open_metrics_float(v: f64) -> String {
    // The cases upstream hardcodes.
    if v == 1.0 {
        return "1.0".into();
    }
    if v == 0.0 {
        return "0.0".into();
    }
    if v == -1.0 {
        return "-1.0".into();
    }
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() { "+Inf" } else { "-Inf" }.into();
    }
    let sci = format!("{v:e}");
    let exp: i32 = sci
        .split_once('e')
        .and_then(|(_, e)| e.parse().ok())
        .unwrap_or(0);
    if !(-4..21).contains(&exp) {
        // Go writes a signed, zero-padded two-digit exponent: `1e-05`.
        let (mantissa, _) = sci.split_once('e').unwrap_or((sci.as_str(), "0"));
        let sign = if exp < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exp.abs());
    }
    let s = format!("{v}");
    if s.contains(['e', '.']) {
        s
    } else {
        format!("{s}.0")
    }
}

/// The labels `absent(v)` gives its synthesized sample, as Prometheus'
/// `createLabelsForAbsentFunction` derives them: none unless `v` is a
/// selector; else each label's first equality matcher sets it, any other
/// matcher on it (a later equality included) removes it, `__name__` is
/// skipped, and an empty value is no label.
fn absent_labels(v: &Expr) -> BTreeMap<String, String> {
    let Expr::VectorSelector(vs) = v else {
        return BTreeMap::new();
    };
    let mut labels = BTreeMap::new();
    let mut set = std::collections::HashSet::new();
    for m in &vs.matchers.matchers {
        if m.name == "__name__" {
            continue;
        }
        if matches!(m.op, MatchOp::Equal) && set.insert(m.name.as_str()) {
            labels.insert(m.name.clone(), m.value.clone());
        } else {
            labels.remove(&m.name);
        }
    }
    labels.retain(|_, value| !value.is_empty());
    labels
}

/// Extract the `info` data-label selector's matchers. Unlike an ordinary
/// selector these are **info-metric-side** and may carry regex / multiple
/// `__name__` matchers (which pick the info metric(s)), so they bypass the
/// single-metric `vs_parts` restriction and are kept symbolic.
fn info_selector(expr: &Expr) -> Result<Vec<InfoMatcher>> {
    match expr {
        Expr::VectorSelector(vs) => Ok(vs
            .matchers
            .matchers
            .iter()
            .map(|m| InfoMatcher {
                label: m.name.clone(),
                op: compare_op(&m.op),
                value: m.value.clone(),
            })
            .collect()),
        Expr::Paren(p) => info_selector(&p.expr),
        other => Err(LoweringError::UnsupportedFeature(format!(
            "`info` data-label selector must be a label-matcher set, got `{other}`"
        ))),
    }
}

/// `clamp(v, min, max)` returns no series when `max < min` (Prometheus
/// `funcClamp`), and a projection cannot drop rows, so the series pass a
/// `Filter { NOT (max < min) }` first. Written as a negation so NaN bounds
/// still pass. Constant bounds in order need no filter.
fn clamp_bounds_filter(min: &Scalar, max: &Scalar, child: Unresolved) -> Unresolved {
    if let (
        Scalar::Literal(ScalarValue::Float64(min)),
        Scalar::Literal(ScalarValue::Float64(max)),
    ) = (min, max)
    {
        if max.partial_cmp(min) != Some(std::cmp::Ordering::Less) {
            return child;
        }
    }
    Unresolved::Filter {
        pred: Predicate(Scalar::Not(Box::new(Scalar::Compare {
            left: Box::new(max.clone()),
            op: CompareOpKind::Lt,
            right: Box::new(min.clone()),
            semantics: PROMQL,
        }))),
        child: Rc::new(child),
    }
}

/// Collect the metric names of every vector/matrix selector reachable in
/// `expr`: the metrics whose declared type and sample interval
/// ([`PromqlLowerer::lower_query`]) lowering looks up. Skips selectors that
/// lowering rejects, such as `{le="…"}` with no metric name.
fn collect_metric_names(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::VectorSelector(vs) => {
            if let Ok((metric, ..)) = vs_parts(vs) {
                out.push(metric);
            }
        }
        Expr::MatrixSelector(ms) => {
            if let Ok((metric, ..)) = vs_parts(&ms.vs) {
                out.push(metric);
            }
        }
        _ => children(expr)
            .into_iter()
            .for_each(|child| collect_metric_names(child, out)),
    }
}

/// Decide `PerEntity` vs `Reduce(by)` for a canonical `Aggregate`, entirely
/// from local PromQL semantics: the keys and whether this operation preserves
/// each input series. It never infers entity reduction from the child DAG's
/// temporal shape. `without()` is applied
/// separately, post-hoc, by `mark_without` — see its doc for why that's still
/// correct here.
fn reduction_for(keys: &[ColumnRef], per_entity: bool) -> Reduction<ColumnRef> {
    if keys.is_empty() && per_entity {
        Reduction::PerEntity
    } else {
        Reduction::Reduce(GroupKeys::by(keys.to_vec()))
    }
}

/// `Aggregate{reduction, [intent]}` directly over an existing Unresolved sub-DAG — the
/// OUTER level of a two-level aggregation such as `sum(rate(…))` or the
/// `Aggregate{[Quantile]}` that wraps a `histogram_quantile` argument.
fn outer_aggregate(
    keys: Vec<ColumnRef>,
    intent: AggIntent<ColumnRef>,
    child: Unresolved,
) -> Unresolved {
    let reduction = reduction_for(&keys, intent.is_per_series());
    Unresolved::Aggregate {
        reduction,
        measures: vec![intent],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: Rc::new(child),
    }
}

/// A temporal range function over a subquery consumes each series' subquery
/// samples independently. Unlike an ordinary outer aggregate, this cannot be
/// inferred from the intent: `max` is cross-series in `max(v)`, but per-series
/// in `max_over_time(v[...])`.
fn per_series_aggregate(
    keys: Vec<ColumnRef>,
    intent: AggIntent<ColumnRef>,
    child: Unresolved,
) -> Unresolved {
    let reduction = reduction_for(&keys, true);
    Unresolved::Aggregate {
        reduction,
        measures: vec![intent],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: Rc::new(child),
    }
}

fn filtered_source(metric: String, matchers: Vec<Scalar>, shift: TimeShift) -> Unresolved {
    let scan = Unresolved::Scan {
        source: Source::TimeSeries { metric },
        predicates: matchers.into_iter().map(Predicate).collect(),
        // Usage-derived (PromQL is schemaless) — the schema resolver fills this in.
        schema: None,
        qualifier: None,
    };
    if shift.is_identity() {
        scan
    } else {
        Unresolved::TimeShift {
            shift,
            child: Rc::new(scan),
        }
    }
}

/// Unwrap a (possibly parenthesised) string literal — `count_values` labels and
/// `label_replace`/`label_join` arguments are all string literals, sometimes
/// wrapped in parens (`count_values((("v")), …)`).
fn expr_str(expr: &Expr) -> Result<String> {
    match expr {
        Expr::StringLiteral(s) => Ok(s.val.clone()),
        Expr::Paren(p) => expr_str(&p.expr),
        other => Err(LoweringError::InvalidParameter(format!(
            "expected a string literal, got `{other}`"
        ))),
    }
}

/// A `count_values` string parameter (the synthesized label name).
fn str_param(agg: &AggregateExpr) -> Result<String> {
    match &agg.param {
        Some(e) => expr_str(e),
        None => Err(LoweringError::MissingArgument(
            "`count_values` label parameter".into(),
        )),
    }
}

/// A call's `idx`-th argument as a string literal (`label_replace`/`label_join`).
fn str_arg(call: &Call, idx: usize) -> Result<String> {
    expr_str(arg(call, idx)?)
}

/// Resolve an aggregation's grouping modifier into a `(keys, without)` pair.
///
/// `by(labels)` → the kept labels, `without = false`. `without(labels)` → the
/// **excluded** labels, `without = true`: the kept set (the complement) can't be
/// enumerated under an open usage-derived schema, so it is deferred to the
/// runtime and only the excluded positions are carried (issue ProjectASAP/ASAPPlanner#39). Both forms
/// canonicalise their label set (sort + dedup) so equivalent groupings lower
/// identically. PromQL labels have no table qualifier → `ColumnRef::Named`.
fn resolve_group(agg: &AggregateExpr) -> Result<(Vec<ColumnRef>, bool)> {
    let canon = |labels: &[String]| -> Vec<ColumnRef> {
        let mut keys = labels.to_vec();
        keys.sort();
        keys.dedup();
        keys.into_iter().map(ColumnRef::Named).collect()
    };
    match &agg.modifier {
        None => Ok((vec![], false)),
        Some(LabelModifier::Include(ls)) => Ok((canon(&ls.labels), false)),
        Some(LabelModifier::Exclude(ls)) => Ok((canon(&ls.labels), true)),
    }
}

// ── Free helpers ──────────────────────────────────────────────────────────────

fn vs_parts(vs: &VectorSelector) -> Result<(String, Vec<Scalar>, TimeShift)> {
    // A non-equality `__name__` matcher (`=~` / `!~` / `!=`) selects *across*
    // metric names. `Source::TimeSeries { metric }` carries a single concrete
    // metric name, so there is no representation for a regex/negated name
    // match — reject rather than mislower it to a literal metric named after
    // the pattern (issue ProjectASAP/ASAPPlanner#67). An equality `__name__` (`{__name__="up"}`)
    // still names the metric below.
    if let Some(m) = vs
        .matchers
        .matchers
        .iter()
        .find(|m| m.name == "__name__" && !matches!(m.op, MatchOp::Equal))
    {
        return Err(LoweringError::UnsupportedFeature(format!(
            "non-equality `__name__` matcher ({}{:?}) selects across metric names, \
             which has no single-metric canonical representation",
            m.name, m.op
        )));
    }
    // A selector with no metric name (`{job="a"}`) selects across every
    // metric, which one `Source::TimeSeries { metric }` cannot represent
    // either; reject it, as the MetricsQL frontend does.
    let metric = vs
        .name
        .clone()
        .or_else(|| {
            vs.matchers
                .matchers
                .iter()
                .find(|m| m.name == "__name__")
                .map(|m| m.value.clone())
        })
        .filter(|metric| !metric.is_empty())
        .ok_or_else(|| {
            LoweringError::UnsupportedFeature("selector without one exact metric name".into())
        })?;
    // Label matchers are an unordered set: `{a="1",b="2"}` and `{b="2",a="1"}`
    // select the same series. Canonicalise by (name, value) so equivalent
    // selectors lower to identical predicates.
    let mut ms: Vec<&Matcher> = vs
        .matchers
        .matchers
        .iter()
        .filter(|m| m.name != "__name__")
        .collect();
    ms.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.value.cmp(&b.value)));
    let matchers = ms.into_iter().map(matcher_to_compare).collect();
    let shift = time_shift(vs.offset.as_ref(), vs.at.as_ref())?;
    Ok((metric, matchers, shift))
}

/// Convert the parser's `offset` / `@` modifiers into a [`TimeShift`] (issue
/// ProjectASAP/ASAPPlanner#40). Offset is signed milliseconds; `@ <ts>` (parser seconds → ms) becomes
/// an absolute anchor, `@ start()`/`@ end()` the range bounds.
fn time_shift(offset: Option<&Offset>, at: Option<&ParserAtModifier>) -> Result<TimeShift> {
    let offset_ms = match offset {
        None => 0,
        Some(Offset::Pos(d)) => duration_ms(*d)?,
        Some(Offset::Neg(d)) => -duration_ms(*d)?,
    };
    let at = match at {
        None => None,
        Some(ParserAtModifier::Start) => Some(AtModifier::Start),
        Some(ParserAtModifier::End) => Some(AtModifier::End),
        Some(ParserAtModifier::At(t)) => Some(AtModifier::Timestamp(system_time_ms(*t)?)),
    };
    Ok(TimeShift { offset_ms, at })
}

/// A `Duration` as `i64` milliseconds, rejecting an overflow rather than
/// silently truncating a pathologically large `offset`.
fn duration_ms(d: Duration) -> Result<i64> {
    i64::try_from(d.as_millis()).map_err(|_| {
        LoweringError::InvalidParameter("offset duration overflows i64 milliseconds".into())
    })
}

/// A `SystemTime` (`@ <ts>`) as `i64` milliseconds since the Unix epoch, signed
/// so pre-epoch anchors (the parser permits them) are preserved.
fn system_time_ms(t: SystemTime) -> Result<i64> {
    let ms = match t.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()),
        Err(e) => i64::try_from(e.duration().as_millis()).map(|ms| -ms),
    };
    ms.map_err(|_| {
        LoweringError::InvalidParameter("`@` timestamp overflows i64 milliseconds".into())
    })
}

fn compare_op(op: &MatchOp) -> CompareOpKind {
    match op {
        MatchOp::Equal => CompareOpKind::Eq,
        MatchOp::NotEqual => CompareOpKind::Ne,
        MatchOp::Re(_) => CompareOpKind::Regex,
        MatchOp::NotRe(_) => CompareOpKind::NotRegex,
    }
}

fn matcher_to_compare(m: &Matcher) -> Scalar {
    Scalar::Compare {
        left: Box::new(Scalar::Column(ColumnRef::Named(m.name.clone()))),
        op: compare_op(&m.op),
        right: Box::new(Scalar::Literal(ScalarValue::Utf8(m.value.clone()))),
        semantics: PROMQL,
    }
}

fn extract_matrix(expr: &Expr) -> Result<(String, Vec<Scalar>, Duration, TimeShift)> {
    match expr {
        Expr::MatrixSelector(ms) => {
            let (metric, matchers, shift) = vs_parts(&ms.vs)?;
            Ok((metric, matchers, ms.range, shift))
        }
        Expr::Paren(p) => extract_matrix(&p.expr),
        // A range-vector function argument must be a (parenthesised) matrix
        // selector. Do NOT descend through an arbitrary `Call` — that would
        // silently strip an unsupported wrapper (`rate(deriv(m[5m]))` lowering
        // as `rate(m[5m])`). Reject instead.
        other => Err(LoweringError::UnsupportedFeature(format!(
            "expected a range-vector (matrix) argument, got `{other}`"
        ))),
    }
}

fn arg(call: &Call, idx: usize) -> Result<&Expr> {
    call.args
        .args
        .get(idx)
        .map(|b| b.as_ref())
        .ok_or_else(|| LoweringError::MissingArgument(format!("{} arg #{idx}", call.func.name)))
}

fn num_arg(call: &Call, idx: usize) -> Result<f64> {
    num_expr(arg(call, idx)?)
}

fn num_param(agg: &AggregateExpr) -> Result<f64> {
    match &agg.param {
        Some(e) => num_expr(e),
        None => Err(LoweringError::MissingArgument(
            "aggregate parameter (k / φ)".into(),
        )),
    }
}

fn num_expr(expr: &Expr) -> Result<f64> {
    match expr {
        Expr::NumberLiteral(n) => Ok(n.val),
        Expr::Paren(p) => num_expr(&p.expr),
        Expr::Unary(u) => Ok(-num_expr(&u.expr)?),
        // Constant-fold a pure scalar arithmetic expression — the parser does
        // not fold `10*1024*1024` / `24 * 3600`. A `modifier` (vector matching)
        // or a non-arithmetic operator means it is not a pure scalar.
        Expr::Binary(b) if b.modifier.is_none() => {
            let (l, r) = (num_expr(&b.lhs)?, num_expr(&b.rhs)?);
            let id = b.op.id();
            if id == token::T_ADD {
                Ok(l + r)
            } else if id == token::T_SUB {
                Ok(l - r)
            } else if id == token::T_MUL {
                Ok(l * r)
            } else if id == token::T_DIV {
                Ok(l / r)
            } else if id == token::T_MOD {
                Ok(l % r)
            } else if id == token::T_POW {
                Ok(l.powf(r))
            } else {
                Err(LoweringError::InvalidParameter(
                    "non-arithmetic operator in scalar expression".into(),
                ))
            }
        }
        // `min_of`/`max_of` are n-ary *scalar* reducers (issue ProjectASAP/ASAPPlanner#89). Fold them
        // when every argument is itself a constant scalar — this is the only
        // form the intent algebra can hold (there is no scalar min/max node). A
        // non-constant argument (`min_of(step(), 1s)`) fails the recursive fold
        // and propagates the error, so it stays rejected. Like Go's
        // `math.Min`/`Max`, any NaN argument makes the result NaN (`f64::min`/
        // `max` would skip it).
        Expr::Call(c) if is_scalar_reducer_fn(c.func.name) => {
            let is_min = c.func.name == "min_of";
            let reduce = |a: f64, b: f64| {
                if a.is_nan() || b.is_nan() {
                    f64::NAN
                } else if is_min {
                    a.min(b)
                } else {
                    a.max(b)
                }
            };
            c.args
                .args
                .iter()
                .map(|a| num_expr(a))
                .reduce(|acc, v| Ok(reduce(acc?, v?)))
                .ok_or_else(|| {
                    LoweringError::MissingArgument(format!("{} needs an argument", c.func.name))
                })?
        }
        other => Err(LoweringError::InvalidParameter(format!(
            "expected a numeric scalar, got `{other}`"
        ))),
    }
}

/// The n-ary scalar min/max reducers, foldable when all arguments are constant
/// scalars (issue ProjectASAP/ASAPPlanner#89).
fn is_scalar_reducer_fn(name: &str) -> bool {
    matches!(name, "min_of" | "max_of")
}

/// `topk`/`bottomk`/`limitk` k parameter, as Prometheus reads it: truncated
/// toward zero, with any `k < 1` selecting nothing (returned as 0). NaN and a
/// k that overflows int64 are errors.
fn count_param(agg: &AggregateExpr) -> Result<u64> {
    // Prometheus's `maxInt64`: the largest float64 below 2^63.
    const MAX_K: f64 = 9_223_372_036_854_774_784.0;
    let v = num_param(agg)?;
    if v < 1.0 {
        Ok(0)
    } else if v.is_nan() || v >= MAX_K {
        Err(LoweringError::InvalidParameter(format!(
            "topk/bottomk/limitk k must be a number below 2^63, got {v}"
        )))
    } else {
        Ok(v as u64)
    }
}

/// `limit_ratio` ratio parameter — a finite value; Prometheus clamps it to
/// `[-1, 1]` (a negative ratio selects the complementary fraction). A non-finite
/// ratio (`limit_ratio(NaN, …)`) or a dynamic one (`time() % 17/17`, which
/// `num_param` can't fold) is rejected (issue ProjectASAP/ASAPPlanner#86).
fn ratio_param(agg: &AggregateExpr) -> Result<f64> {
    let r = num_param(agg)?;
    if !r.is_finite() {
        return Err(LoweringError::InvalidParameter(format!(
            "limit_ratio ratio must be finite, got {r}"
        )));
    }
    Ok(r.clamp(-1.0, 1.0))
}

/// Preserve the full Prometheus quantile parameter domain, including special values.
fn binop(id: token::TokenId) -> Result<BinaryOpKind> {
    Ok(if id == token::T_ADD {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Add)
    } else if id == token::T_SUB {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Sub)
    } else if id == token::T_MUL {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Mul)
    } else if id == token::T_DIV {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Div)
    } else if id == token::T_MOD {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Mod)
    } else if id == token::T_POW {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Pow)
    } else if id == token::T_ATAN2 {
        BinaryOpKind::Arithmetic(ArithmeticOpKind::Atan2)
    } else if id == token::T_EQLC {
        BinaryOpKind::Compare(CompareOpKind::Eq)
    } else if id == token::T_NEQ {
        BinaryOpKind::Compare(CompareOpKind::Ne)
    } else if id == token::T_LSS {
        BinaryOpKind::Compare(CompareOpKind::Lt)
    } else if id == token::T_LTE {
        BinaryOpKind::Compare(CompareOpKind::Le)
    } else if id == token::T_GTR {
        BinaryOpKind::Compare(CompareOpKind::Gt)
    } else if id == token::T_GTE {
        BinaryOpKind::Compare(CompareOpKind::Ge)
    } else if id == token::T_LAND {
        BinaryOpKind::Set(PromQLVectorSetOpKind::And)
    } else if id == token::T_LOR {
        BinaryOpKind::Set(PromQLVectorSetOpKind::Or)
    } else if id == token::T_LUNLESS {
        BinaryOpKind::Set(PromQLVectorSetOpKind::Unless)
    } else {
        return Err(LoweringError::UnsupportedFeature(format!(
            "binary operator token {id}"
        )));
    })
}
