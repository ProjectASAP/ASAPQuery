//! Structural ClickHouse syntax normalization before DataFusion type inference.
use datafusion::sql::sqlparser::ast::{
    visit_expressions, visit_expressions_mut, AccessExpr, BinaryOperator, CastKind,
    DataType as SqlDataType, DateTimeField, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentList, FunctionArguments, Ident, Interval, ObjectName, ObjectNamePart, Query,
    SelectItem, SetExpr, Statement, Subscript, TimezoneInfo, UnaryOperator, Value, VisitMut,
    VisitorMut,
};
use std::ops::ControlFlow;

use super::collection_udfs::MAP_UDF_NAME;
use crate::error::SqlError;

/// Rewrites ClickHouse spellings DataFusion does not know into ones it
/// does; an error for a call to one of them that is not well formed.
pub(super) fn normalize(statement: &mut Statement) -> Result<(), SqlError> {
    struct PreserveNames;
    impl VisitorMut for PreserveNames {
        type Break = ();
        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            fn preserve(body: &mut SetExpr) {
                match body {
                    SetExpr::Select(select) => {
                        for item in &mut select.projection {
                            if let SelectItem::UnnamedExpr(expr) = item {
                                let mut changed = false;
                                let _: ControlFlow<()> = visit_expressions_mut(expr, |node| {
                                    changed |= normalize_map_access(node);
                                    ControlFlow::Continue(())
                                });
                                let _: ControlFlow<()> = visit_expressions(expr, |candidate| {
                                    if let Expr::Function(function) = candidate {
                                        changed |=
                                            unquoted_name(&function.name).is_some_and(|name| {
                                                matches!(
                                                    name.to_ascii_lowercase().as_str(),
                                                    "modulo"
                                                        | "map"
                                                        | "mapconcat"
                                                        | "arrayelement"
                                                        | "tupleelement"
                                                        | "quantile"
                                                        | "percentile"
                                                        | "dateadd"
                                                        | "date_add"
                                                )
                                            });
                                    }
                                    ControlFlow::Continue(())
                                });
                                if changed {
                                    let alias = Ident::with_quote('"', expr.to_string());
                                    let value =
                                        std::mem::replace(expr, Expr::Value(Value::Null.into()));
                                    *item = SelectItem::ExprWithAlias { expr: value, alias };
                                }
                            }
                        }
                    }
                    SetExpr::SetOperation { left, right, .. } => {
                        preserve(left);
                        preserve(right);
                    }
                    _ => {}
                }
            }
            preserve(&mut query.body);
            ControlFlow::Continue(())
        }
    }
    let _: ControlFlow<()> = statement.visit(&mut PreserveNames);
    let rewritten = visit_expressions_mut(statement, |expr| {
        normalize_map_access(expr);
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        match approx_percentile_call(function)
            .transpose()
            .or_else(|| dateadd_as_interval_arithmetic(function).transpose())
        {
            Some(Ok(rewritten)) => {
                *expr = rewritten;
                return ControlFlow::Continue(());
            }
            Some(Err(error)) => return ControlFlow::Break(error),
            None => {}
        }
        if unquoted_name(&function.name).is_some_and(|name| name.eq_ignore_ascii_case("map")) {
            function.name = ObjectName::from(vec![Ident::new(MAP_UDF_NAME)]);
            return ControlFlow::Continue(());
        }
        if !unquoted_name(&function.name).is_some_and(|name| name.eq_ignore_ascii_case("modulo"))
            || !matches!(function.parameters, FunctionArguments::None)
            || !plain_call(function)
        {
            return ControlFlow::Continue(());
        }
        let Some(&[left, right]) = unnamed_args(&function.args).as_deref() else {
            return ControlFlow::Continue(());
        };
        *expr = Expr::BinaryOp {
            left: Box::new(left.clone()),
            op: BinaryOperator::Modulo,
            right: Box::new(right.clone()),
        };
        ControlFlow::Continue(())
    });
    match rewritten {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// `quantile(φ)(v)` (ClickHouse's parametric form) and `quantile(φ, v)`,
/// with a level `φ` in `[0, 1]`, and `percentile(v, p)`, with `p` in
/// percent, as `approx_percentile_cont(v, φ)`; `None` for a call to
/// another function, an error for a call to one of these that is not well
/// formed.
fn approx_percentile_call(function: &Function) -> Result<Option<Expr>, SqlError> {
    let Some(name) = unquoted_name(&function.name).map(str::to_ascii_lowercase) else {
        return Ok(None);
    };
    let invalid = |message: &str| SqlError::InvalidExpression(format!("{name}: {message}"));
    let args = match name.as_str() {
        "quantile" | "percentile" if plain_call(function) => unnamed_args(&function.args),
        _ => return Ok(None),
    };
    let (value, level) = match (name.as_str(), &function.parameters, args.as_deref()) {
        ("quantile", FunctionArguments::List(parameters), Some(&[value])) => {
            let Some(&[level]) = unnamed_list(parameters).as_deref() else {
                return Err(invalid("write quantile(φ)(v) with one level φ"));
            };
            (
                value,
                quantile_level(level)
                    .ok_or_else(|| invalid("the level φ must be a number in [0, 1]"))?,
            )
        }
        ("quantile", FunctionArguments::None, Some(&[level, value])) => (
            value,
            quantile_level(level)
                .ok_or_else(|| invalid("the level φ must be a number in [0, 1]"))?,
        ),
        ("quantile", ..) => return Err(invalid("write quantile(φ)(v) or quantile(φ, v)")),
        ("percentile", FunctionArguments::None, Some(&[value, percent])) => (
            value,
            percent_as_level(percent).ok_or_else(|| {
                invalid(
                    "p is a percent above 1 and at most 100 (at or below 1 it could be a \
                     fraction: write quantile(φ)(v) for one)",
                )
            })?,
        ),
        _ => return Err(invalid("write percentile(v, p)")),
    };
    Ok(Some(call(
        "approx_percentile_cont",
        vec![value.clone(), level],
    )))
}

/// `level` when it is a number literal in `[0, 1]`.
fn quantile_level(level: &Expr) -> Option<Expr> {
    let text = number_literal(level)?;
    let value: f64 = text.parse().ok()?;
    (0.0..=1.0).contains(&value).then(|| level.clone())
}

/// The level `p / 100` of a percent literal `p` in `(1, 100]`, as ASAPQuery
/// reads `PERCENTILE(v, p)` above 1. Written by moving the literal's
/// decimal point, so `99.9` is exactly the literal `0.999`.
fn percent_as_level(percent: &Expr) -> Option<Expr> {
    let text = number_literal(percent)?;
    let value: f64 = text.parse().ok()?;
    if !(value > 1.0 && value <= 100.0) || !text.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return None;
    }
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let whole = format!("{whole:0>3}");
    let (whole, moved) = whole.split_at(whole.len() - 2);
    let fraction = format!("{moved}{fraction}");
    let fraction = match fraction.trim_end_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    let whole = match whole.trim_start_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    Some(Expr::value(Value::Number(
        format!("{whole}.{fraction}"),
        false,
    )))
}

/// The text of a number literal.
fn number_literal(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Value(literal) => match &literal.value {
            Value::Number(text, _) => Some(text),
            _ => None,
        },
        _ => None,
    }
}

/// `DATEADD(unit, n, t)` (or `date_add`) as `t + INTERVAL n UNIT` (`t -
/// INTERVAL |n| UNIT` for a negative `n`), with a datetime string `t` cast
/// to a timestamp; `None` for a call to another function, an error for a
/// `DATEADD` that is not a whole number of seconds, minutes, hours or
/// days. The unit is named in full or by SQL Server's and ClickHouse's
/// abbreviations (`s`/`ss`, `mi`/`n`, `h`/`hh`, `d`/`dd`); not by `m`,
/// which is a minute in some dialects and a month in others.
fn dateadd_as_interval_arithmetic(function: &Function) -> Result<Option<Expr>, SqlError> {
    let Some(name) = unquoted_name(&function.name).map(str::to_ascii_lowercase) else {
        return Ok(None);
    };
    if !matches!(name.as_str(), "dateadd" | "date_add") {
        return Ok(None);
    }
    let invalid = |message: &str| SqlError::InvalidExpression(format!("{name}: {message}"));
    let args = match (plain_call(function), &function.parameters) {
        (true, FunctionArguments::None) => unnamed_args(&function.args),
        _ => None,
    };
    let Some(&[unit, count, time]) = args.as_deref() else {
        return Err(invalid("write DATEADD(unit, n, t)"));
    };
    let unit = match unit {
        Expr::Identifier(ident) => Some(ident.value.to_ascii_lowercase()),
        Expr::Value(literal) => match &literal.value {
            Value::SingleQuotedString(text) => Some(text.to_ascii_lowercase()),
            _ => None,
        },
        _ => None,
    };
    let unit = match unit.as_deref() {
        Some("s" | "ss" | "second" | "seconds") => DateTimeField::Second,
        Some("mi" | "n" | "minute" | "minutes") => DateTimeField::Minute,
        Some("h" | "hh" | "hour" | "hours") => DateTimeField::Hour,
        Some("d" | "dd" | "day" | "days") => DateTimeField::Day,
        _ => return Err(invalid("the unit is a second, minute, hour or day")),
    };
    let (negative, count) = match count {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => (true, expr.as_ref()),
        count => (false, count),
    };
    let Some(count) = number_literal(count).filter(|text| text.parse::<u64>().is_ok()) else {
        return Err(invalid("n is a whole number"));
    };
    let time = match time {
        Expr::Value(literal) if matches!(literal.value, Value::SingleQuotedString(_)) => {
            Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(time.clone()),
                data_type: SqlDataType::Timestamp(None, TimezoneInfo::None),
                array: false,
                format: None,
            }
        }
        time => time.clone(),
    };
    let interval = Expr::Interval(Interval {
        value: Box::new(Expr::value(Value::Number(count.to_string(), false))),
        leading_field: Some(unit),
        leading_precision: None,
        last_field: None,
        fractional_seconds_precision: None,
    });
    Ok(Some(Expr::BinaryOp {
        left: Box::new(time),
        op: match negative {
            true => BinaryOperator::Minus,
            false => BinaryOperator::Plus,
        },
        right: Box::new(interval),
    }))
}

/// Whether `function` is a plain call: no `FILTER`, `OVER`, null treatment
/// or `WITHIN GROUP`.
fn plain_call(function: &Function) -> bool {
    function.filter.is_none()
        && function.over.is_none()
        && function.null_treatment.is_none()
        && function.within_group.is_empty()
}

/// The arguments of `arguments`, each an unnamed expression, or `None`.
fn unnamed_args(arguments: &FunctionArguments) -> Option<Vec<&Expr>> {
    match arguments {
        FunctionArguments::List(list) => unnamed_list(list),
        _ => None,
    }
}

/// The arguments of `list`, each an unnamed expression, without `DISTINCT`
/// or clauses, or `None`.
fn unnamed_list(list: &FunctionArgumentList) -> Option<Vec<&Expr>> {
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect()
}

/// The call `name(args)`.
fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            clauses: vec![],
            args: args
                .into_iter()
                .map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)))
                .collect(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The name of a single-part, unquoted function name such as `modulo`.
fn unquoted_name(name: &ObjectName) -> Option<&str> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] if ident.quote_style.is_none() => Some(&ident.value),
        _ => None,
    }
}

/// Rewrites a bracket-only access chain such as `m['k'][1]` into nested
/// `arrayElement` calls. Chains with a dot access or a slice stay unchanged.
fn normalize_map_access(expression: &mut Expr) -> bool {
    let Expr::CompoundFieldAccess { access_chain, .. } = expression else {
        return false;
    };
    if access_chain.is_empty()
        || access_chain
            .iter()
            .any(|access| !matches!(access, AccessExpr::Subscript(Subscript::Index { .. })))
    {
        return false;
    }
    let Expr::CompoundFieldAccess { root, access_chain } =
        std::mem::replace(expression, Expr::Value(Value::Null.into()))
    else {
        unreachable!()
    };
    let mut input = *root;
    for access in access_chain {
        let AccessExpr::Subscript(Subscript::Index { index }) = access else {
            unreachable!()
        };
        input = call("arrayElement", vec![input, index]);
    }
    *expression = input;
    true
}
