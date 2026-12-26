//! MetricsQL AST → the name-based `UnresolvedOp` tree → the unified operator DAG.

use asap_types::ir::Slot;
use std::{rc::Rc, time::Duration};

use asap_frontend_common::{resolve_root, UnresolvedOp as U, UnresolvedScalar};
use asap_types::ir::operator::{
    AggIntent, BinaryOpKind, GroupKeys, GroupSide, PromQLVectorSetOpKind, Reduction, Source,
    VectorGrouping, VectorMatch, VectorMatchKind,
};
use asap_types::ir::scalar::{ArithmeticOpKind, ColumnRef, CompareOpKind, Predicate, ScalarValue};
use asap_types::ir::{ExprSemantics, TimeRangeKind};
use asap_types::workload::{DurationMs, PlanningWorkload, QueryLanguage, WorkloadError};
use metricsql_parser::ast::{
    AggregateModifier, BinModifier, DurationExpr, Expr, MetricExpr, RollupExpr,
    VectorMatchCardinality, VectorMatchModifier,
};
use metricsql_parser::functions::{AggregateFunction, BuiltinFunction, RollupFunction};
use metricsql_parser::label::{LabelFilter, LabelFilterOp, NAME_LABEL};
use thiserror::Error;

pub use metricsql_parser::ast::Expr as MetricsqlExpr;

#[cfg(feature = "test-support")]
pub mod test_support;

#[derive(Debug, Error)]
pub enum MetricsqlError {
    #[error("MetricsQL parse error: {0}")]
    Parse(String),
    #[error("expected a MetricsQL workload, got {0}")]
    WrongLanguage(String),
    #[error("invalid MetricsQL workload: {0}")]
    InvalidWorkload(#[from] WorkloadError),
    #[error("unsupported MetricsQL feature: {0}")]
    UnsupportedFeature(String),
    #[error("MetricsQL column resolution failed: {0}")]
    Resolve(String),
}

pub(crate) fn parse_metricsql(query: &str) -> Result<MetricsqlExpr, MetricsqlError> {
    metricsql_parser::parser::parse(query).map_err(|e| MetricsqlError::Parse(e.to_string()))
}

/// Lower every MetricsQL workload entry, as `lower_promql_query_workload`
/// does for PromQL: a bare instant selector reads the latest sample within
/// its metric's `sample_interval` in the data workload's sources, and fails
/// with [`WorkloadError::MissingSampleInterval`] when that metric declares
/// none.
pub fn lower_metricsql_query_workload(
    workload: &PlanningWorkload,
) -> Result<Vec<asap_types::ir::QueryRoot>, MetricsqlError> {
    if !matches!(workload.query_workload.language, QueryLanguage::MetricsQL) {
        return Err(MetricsqlError::WrongLanguage(format!(
            "{:?}",
            workload.query_workload.language
        )));
    }
    workload.validate()?;
    let sample_interval_of = |metric: &str| {
        workload
            .sample_interval_of(metric)
            .map(|DurationMs(ms)| Duration::from_millis(ms))
    };
    workload
        .query_workload
        .entries()
        .map(|entry| lower_with_sample_intervals(&entry.query.0, &sample_interval_of))
        .collect()
}

/// Lower one query with each metric's sample interval from
/// `sample_interval_of`, `None` when the metric declares none: a bare
/// instant selector over it then fails with
/// [`WorkloadError::MissingSampleInterval`].
pub(crate) fn lower_with_sample_intervals(
    query: &str,
    sample_interval_of: &dyn Fn(&str) -> Option<Duration>,
) -> Result<asap_types::ir::QueryRoot, MetricsqlError> {
    let ast = parse_metricsql(query)?;
    if let Expr::NumberLiteral(number) = &ast {
        return Ok(asap_types::ir::QueryRoot::Scalar(
            asap_types::ir::ScalarExpr::literal_f64(number.value),
        ));
    }
    let unresolved = Lowerer { sample_interval_of }.lower(&ast)?;
    resolve_root(&unresolved)
        .map(asap_types::ir::QueryRoot::Operator)
        .map_err(|e| MetricsqlError::Resolve(e.to_string()))
}

struct Lowerer<'a> {
    /// What a bare instant selector over a metric looks back; `None` when
    /// the metric declares no sample interval.
    sample_interval_of: &'a dyn Fn(&str) -> Option<Duration>,
}

impl Lowerer<'_> {
    fn lower(&self, expr: &Expr) -> Result<U, MetricsqlError> {
        match expr {
            // An instant selector: the latest sample within the interval.
            Expr::MetricExpression(e) => {
                let scan = self.metric(e)?;
                let metric = e
                    .metric_name()
                    .expect("a lowered selector names its metric");
                Ok(U::TimeRange {
                    range: (self.sample_interval_of)(metric)
                        .ok_or(WorkloadError::MissingSampleInterval)?,
                    kind: TimeRangeKind::Instant,
                    child: Rc::new(scan),
                })
            }
            Expr::Rollup(e) => self.rollup(e),
            Expr::Function(e) => self.function(e),
            Expr::Aggregation(e) => self.aggregate(e),
            Expr::NumberLiteral(_) => {
                Err(unsupported("scalar root requires lower_metricsql_query"))
            }
            // Vector negation negates each sample and drops the metric name,
            // lowered exactly as the PromQL front end does.
            Expr::UnaryOperator(e) => Ok(U::PromqlMap {
                child: Rc::new(self.lower(&e.expr)?),
                sample: UnresolvedScalar::Negative {
                    expr: Box::new(UnresolvedScalar::Column(ColumnRef::SampleValue)),
                    semantics: ExprSemantics::Promql,
                },
                drop_metric_name: true,
            }),
            Expr::BinaryOperator(e) => self.binary(e),
            Expr::Parens(e) if e.expressions.len() == 1 => self.lower(&e.expressions[0]),
            Expr::With(e) => self.lower(&e.expr),
            other => Err(unsupported(format!("AST node `{other}`"))),
        }
    }

    fn metric(&self, metric: &MetricExpr) -> Result<U, MetricsqlError> {
        if metric.has_or_matchers() {
            return Err(unsupported("or-delimited selector matchers"));
        }
        let name = metric
            .metric_name()
            .ok_or_else(|| unsupported("selector without one exact metric name"))?;
        let mut filters: Vec<_> = metric
            .matchers
            .filter_iter()
            .filter(|f| f.label != NAME_LABEL)
            .collect();
        filters.sort_by(|a, b| a.label.cmp(&b.label).then(a.value.cmp(&b.value)));
        Ok(U::Scan {
            source: Source::TimeSeries {
                metric: name.to_owned(),
            },
            predicates: filters.into_iter().map(|f| Predicate(matcher(f))).collect(),
            schema: None,
            qualifier: None,
        })
    }

    fn rollup(&self, rollup: &RollupExpr) -> Result<U, MetricsqlError> {
        if rollup.offset.is_some() || rollup.at.is_some() {
            return Err(unsupported("offset and @ modifiers"));
        }
        if rollup.for_subquery() {
            return Err(unsupported("subquery step or inherited step"));
        }
        match &rollup.window {
            None => self.lower(&rollup.expr),
            // `m[5m]` reads the range itself, not the instant lookback.
            Some(window) => Ok(U::TimeRange {
                range: duration(window)?,
                kind: TimeRangeKind::Range,
                child: Rc::new(match rollup.expr.as_ref() {
                    Expr::MetricExpression(e) => self.metric(e)?,
                    other => self.lower(other)?,
                }),
            }),
        }
    }

    fn function(
        &self,
        function: &metricsql_parser::ast::FunctionExpr,
    ) -> Result<U, MetricsqlError> {
        if function.keep_metric_names {
            return Err(unsupported(
                "keep_metric_names requires metric-name lineage",
            ));
        }
        let BuiltinFunction::Rollup(rollup) = function.function else {
            return Err(unsupported(format!("function `{}`", function.name())));
        };
        let expected_args = if rollup == RollupFunction::QuantileOverTime {
            2
        } else {
            1
        };
        require_arity(function.name(), function.args.len(), expected_args)?;
        let child_index = usize::from(rollup == RollupFunction::QuantileOverTime);
        let child = function
            .args
            .get(child_index)
            .ok_or_else(|| unsupported(format!("missing argument for `{}`", function.name())))?;
        let intent = match rollup {
            RollupFunction::DefaultRollup | RollupFunction::LastOverTime => AggIntent::LastOverTime,
            RollupFunction::FirstOverTime => AggIntent::FirstOverTime,
            RollupFunction::AvgOverTime => AggIntent::Avg { col: None },
            RollupFunction::MinOverTime => AggIntent::Min { col: None },
            RollupFunction::MaxOverTime => AggIntent::Max { col: None },
            RollupFunction::SumOverTime => AggIntent::Sum { col: None },
            RollupFunction::CountOverTime => AggIntent::Count,
            RollupFunction::StddevOverTime => AggIntent::StdDev {
                col: None,
                population: true,
            },
            RollupFunction::StdvarOverTime => AggIntent::Variance {
                col: None,
                population: true,
            },
            RollupFunction::Rate => AggIntent::Rate,
            RollupFunction::IRate => AggIntent::IRate,
            RollupFunction::Increase => AggIntent::Increase,
            RollupFunction::Changes => AggIntent::Changes,
            RollupFunction::Delta => AggIntent::Delta,
            RollupFunction::IDelta => AggIntent::IDelta,
            RollupFunction::Deriv => AggIntent::Deriv,
            RollupFunction::Resets => AggIntent::Resets,
            RollupFunction::MadOverTime => AggIntent::MadOverTime,
            RollupFunction::PresentOverTime => AggIntent::PresentOverTime,
            RollupFunction::AbsentOverTime => AggIntent::AbsentOverTime,
            RollupFunction::QuantileOverTime => AggIntent::Quantile {
                col: None,
                q: Slot::Value(number_arg(&function.args, 0)?),
            },
            _ => {
                return Err(unsupported(format!(
                    "rollup function `{}`",
                    function.name()
                )))
            }
        };
        let child = self.lower(child)?;
        // MetricsQL's implicit window is the evaluation step, which is not
        // known here, so every rollup needs an explicit range.
        if !matches!(
            child,
            U::TimeRange {
                kind: TimeRangeKind::Range,
                ..
            }
        ) {
            return Err(unsupported(format!(
                "{} without an explicit range requires an evaluation step",
                function.name()
            )));
        }
        Ok(aggregate(Reduction::PerEntity, intent, child))
    }

    fn aggregate(
        &self,
        expr: &metricsql_parser::ast::AggregationExpr,
    ) -> Result<U, MetricsqlError> {
        if expr.limit != 0 || expr.keep_metric_names {
            return Err(unsupported("aggregate limit or keep_metric_names"));
        }
        let expected_args = if expr.function == AggregateFunction::Quantile {
            2
        } else {
            1
        };
        require_arity(expr.name(), expr.args.len(), expected_args)?;
        let child_index = expr
            .arg_idx_for_optimization()
            .ok_or_else(|| unsupported(format!("aggregate `{}` arguments", expr.name())))?;
        let intent = match expr.function {
            AggregateFunction::Sum => AggIntent::Sum { col: None },
            AggregateFunction::Avg => AggIntent::Avg { col: None },
            AggregateFunction::Min => AggIntent::Min { col: None },
            AggregateFunction::Max => AggIntent::Max { col: None },
            // `count(v)` counts series, not distinct sample values.
            AggregateFunction::Count => AggIntent::Count,
            AggregateFunction::StdDev => AggIntent::StdDev {
                col: None,
                population: true,
            },
            AggregateFunction::StdVar => AggIntent::Variance {
                col: None,
                population: true,
            },
            AggregateFunction::Group => AggIntent::Group,
            AggregateFunction::Quantile => AggIntent::Quantile {
                col: None,
                q: Slot::Value(number_arg(&expr.args, 0)?),
            },
            _ => return Err(unsupported(format!("aggregate `{}`", expr.name()))),
        };
        let reduction = match &expr.modifier {
            None => Reduction::by(vec![]),
            Some(AggregateModifier::By(v)) => Reduction::by(names(v)),
            Some(AggregateModifier::Without(v)) => Reduction::Reduce(GroupKeys::without(names(v))),
        };
        let child = expr
            .args
            .get(child_index)
            .ok_or_else(|| unsupported("missing aggregate input"))?;
        Ok(aggregate(reduction, intent, self.lower(child)?))
    }

    fn binary(&self, expr: &metricsql_parser::ast::BinaryExpr) -> Result<U, MetricsqlError> {
        let modifier = expr.modifier.as_ref();
        if modifier.is_some_and(|m| m.keep_metric_names) {
            return Err(unsupported(
                "keep_metric_names on a binary operator requires metric-name lineage",
            ));
        }
        let return_bool = modifier.is_some_and(|m| m.return_bool);
        use metricsql_parser::ast::Operator as O;
        let op = match expr.op {
            O::Add => BinaryOpKind::Arithmetic(ArithmeticOpKind::Add),
            O::Sub => BinaryOpKind::Arithmetic(ArithmeticOpKind::Sub),
            O::Mul => BinaryOpKind::Arithmetic(ArithmeticOpKind::Mul),
            O::Div => BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
            O::Mod => BinaryOpKind::Arithmetic(ArithmeticOpKind::Mod),
            O::Pow => BinaryOpKind::Arithmetic(ArithmeticOpKind::Pow),
            O::Atan2 => BinaryOpKind::Arithmetic(ArithmeticOpKind::Atan2),
            O::Eql => BinaryOpKind::Compare(CompareOpKind::Eq),
            O::NotEq => BinaryOpKind::Compare(CompareOpKind::Ne),
            O::Lt => BinaryOpKind::Compare(CompareOpKind::Lt),
            O::Lte => BinaryOpKind::Compare(CompareOpKind::Le),
            O::Gt => BinaryOpKind::Compare(CompareOpKind::Gt),
            O::Gte => BinaryOpKind::Compare(CompareOpKind::Ge),
            O::And => BinaryOpKind::Set(PromQLVectorSetOpKind::And),
            O::Or => BinaryOpKind::Set(PromQLVectorSetOpKind::Or),
            O::Unless => BinaryOpKind::Set(PromQLVectorSetOpKind::Unless),
            O::If | O::IfNot | O::Default => {
                return Err(unsupported(format!("MetricsQL operator `{}`", expr.op)))
            }
        };
        for (scalar, vector, scalar_left) in [
            (&expr.left, &expr.right, true),
            (&expr.right, &expr.left, false),
        ] {
            if let Expr::NumberLiteral(n) = scalar.as_ref() {
                return Ok(U::PromqlScalarOp {
                    child: Rc::new(self.lower(vector)?),
                    scalar: UnresolvedScalar::Literal(ScalarValue::Float64(n.value)),
                    op,
                    scalar_left,
                    return_bool,
                });
            }
        }
        Ok(U::vector_binary(
            op,
            modifier.map(vector_match),
            return_bool,
            self.lower(&expr.left)?,
            self.lower(&expr.right)?,
        ))
    }
}

/// The vector matching a written modifier asks for, as the PromQL frontend
/// lowers it: `on(job)` / `ignoring(instance)` name the matched labels, and
/// `group_left(team)` / `group_right` the many side and the labels it copies
/// from the one side. A modifier without `on`/`ignoring` (the one the
/// parser gives every set operator, as in `a and b`, or `a > bool b`)
/// matches on every label but the metric name, which is `ignoring()`.
fn vector_match(modifier: &BinModifier) -> VectorMatch {
    let (kind, labels) = match &modifier.matching {
        Some(VectorMatchModifier::On(labels)) => (VectorMatchKind::On, labels.as_ref()),
        Some(VectorMatchModifier::Ignoring(labels)) => (VectorMatchKind::Ignoring, labels.as_ref()),
        None => (VectorMatchKind::Ignoring, &[][..]),
    };
    let grouping = match &modifier.card {
        VectorMatchCardinality::ManyToOne(labels) => Some(VectorGrouping {
            side: GroupSide::Left,
            labels: labels.as_ref().to_vec(),
        }),
        VectorMatchCardinality::OneToMany(labels) => Some(VectorGrouping {
            side: GroupSide::Right,
            labels: labels.as_ref().to_vec(),
        }),
        VectorMatchCardinality::OneToOne | VectorMatchCardinality::ManyToMany => None,
    };
    VectorMatch {
        kind,
        labels: labels.to_vec(),
        grouping,
    }
}

fn names(values: &[String]) -> Vec<ColumnRef> {
    values.iter().cloned().map(ColumnRef::Named).collect()
}

fn aggregate(reduction: Reduction<ColumnRef>, intent: AggIntent<ColumnRef>, child: U) -> U {
    U::Aggregate {
        reduction,
        measures: vec![intent],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: Rc::new(child),
    }
}

fn matcher(filter: &LabelFilter) -> UnresolvedScalar {
    let op = match filter.op {
        LabelFilterOp::Equal => CompareOpKind::Eq,
        LabelFilterOp::NotEqual => CompareOpKind::Ne,
        LabelFilterOp::RegexEqual => CompareOpKind::Regex,
        LabelFilterOp::RegexNotEqual => CompareOpKind::NotRegex,
    };
    UnresolvedScalar::Compare {
        left: Box::new(UnresolvedScalar::Column(ColumnRef::Named(
            filter.label.clone(),
        ))),
        op,
        right: Box::new(UnresolvedScalar::Literal(ScalarValue::Utf8(
            filter.value.clone(),
        ))),
        semantics: ExprSemantics::Promql,
    }
}

fn duration(value: &DurationExpr) -> Result<Duration, MetricsqlError> {
    match value {
        DurationExpr::Millis(ms) if *ms >= 0 => Ok(Duration::from_millis(*ms as u64)),
        DurationExpr::StepValue(_) => Err(unsupported("step-relative duration")),
        DurationExpr::Millis(_) => Err(unsupported("negative duration")),
    }
}

fn number_arg(args: &[Expr], index: usize) -> Result<f64, MetricsqlError> {
    match args.get(index) {
        Some(Expr::NumberLiteral(v)) if v.value.is_finite() => Ok(v.value),
        _ => Err(unsupported(format!("numeric argument #{index}"))),
    }
}

fn require_arity(name: &str, actual: usize, expected: usize) -> Result<(), MetricsqlError> {
    if actual == expected {
        Ok(())
    } else {
        Err(unsupported(format!(
            "`{name}` with {actual} arguments; canonical lowering requires exactly {expected}"
        )))
    }
}

fn unsupported(message: impl Into<String>) -> MetricsqlError {
    MetricsqlError::UnsupportedFeature(message.into())
}

/// Lower one MetricsQL query whose metrics are all sampled every
/// `sample_interval`, to an operator root; a scalar query is an error (use
/// [`lower_metricsql_query`]).
pub fn lower_metricsql(
    query: &str,
    sample_interval: Duration,
) -> Result<Rc<asap_types::ir::OperatorNode>, MetricsqlError> {
    match lower_metricsql_query(query, sample_interval)? {
        asap_types::ir::QueryRoot::Operator(node) => Ok(node),
        _ => Err(MetricsqlError::UnsupportedFeature(
            "scalar root: use lower_metricsql_query".into(),
        )),
    }
}

/// Lower scalar constants without fabricating a relational operator. Every
/// metric is sampled every `sample_interval`: a bare instant selector looks
/// back that long for its latest sample.
pub fn lower_metricsql_query(
    query: &str,
    sample_interval: Duration,
) -> Result<asap_types::ir::QueryRoot, MetricsqlError> {
    lower_with_sample_intervals(query, &|_| Some(sample_interval))
}
