//! Matching a SQL request against a planned SQL query whatever absolute
//! time the request's window is written with, as ASAPQuery's SQL pattern
//! matcher does: the plan holds `... WHERE time BETWEEN DATEADD(s, -10,
//! NOW()) AND NOW() ...`, and a client asks for the same window ending at
//! a given time, `... WHERE time BETWEEN DATEADD(s, -10, '2025-10-01
//! 00:00:10') AND '2025-10-01 00:00:10' ...`: the planned query evaluated
//! at 2025-10-01 00:00:10.
//!
//! The windows it reads must be the ones the Planner's SQL frontend plans:
//! a bound's offset here is the window `trailing_window_ms` and
//! `now_minus_interval_ms` read from the same text (a `DATEADD` lowers to
//! the same `INTERVAL` arithmetic), so a request is matched to a planned
//! query only when both read the same window length.

use std::ops::ControlFlow;

use sqlparser::ast::{
    visit_expressions_mut, BinaryOperator, DateTimeField, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, Interval, UnaryOperator, Value,
};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::parser::Parser;

/// A SQL query with the time bounds of its comparisons taken out.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WindowedSql {
    /// The query's text with each time bound written as one placeholder:
    /// what two queries share when they differ only in their windows' time.
    shape: String,
    /// Each time bound, in the order the shape holds them.
    bounds: Vec<TimeBound>,
}

/// A time bound of a comparison, in ms since the epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeBound {
    /// The evaluation time plus this offset (`now()`, `now() - INTERVAL
    /// '10 seconds'`, `DATEADD(s, -10, NOW())`).
    FromNow(i64),
    /// This time (`'2025-10-01 00:00:10'`, `DATEADD(s, -10, '2025-10-01
    /// 00:00:10')`).
    At(i64),
}

/// What a time bound is written as in [`WindowedSql::shape`].
const BOUND_PLACEHOLDER: &str = "__time_bound__";

/// Whether `query` is SQL, as ClickHouse writes it, rather than PromQL: no
/// PromQL expression parses as a SQL statement.
pub fn is_sql(query: &str) -> bool {
    WindowedSql::parse(query).is_some()
}

impl WindowedSql {
    /// `query` (ClickHouse SQL) with its time bounds taken out: every
    /// operand of a `BETWEEN` or of a comparison with a column that is a
    /// time (`now()`, a datetime string, either shifted by `DATEADD` or an
    /// `INTERVAL`); `None` when it does not parse.
    pub(crate) fn parse(query: &str) -> Option<Self> {
        let mut statements = Parser::parse_sql(&ClickHouseDialect {}, query).ok()?;
        let [statement] = statements.as_mut_slice() else {
            return None;
        };
        let mut bounds = Vec::new();
        let mut take_bound = |operand: &mut Expr| {
            if let Some(bound) = time_bound(operand) {
                bounds.push(bound);
                *operand = Expr::Identifier(Ident::new(BOUND_PLACEHOLDER));
            }
        };
        let _: ControlFlow<()> = visit_expressions_mut(statement, |expr| {
            match expr {
                Expr::Between {
                    low,
                    high,
                    negated: false,
                    ..
                } => {
                    take_bound(low);
                    take_bound(high);
                }
                Expr::BinaryOp {
                    left,
                    op:
                        BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq,
                    right,
                } => match (is_column(left), is_column(right)) {
                    (true, false) => take_bound(right),
                    (false, true) => take_bound(left),
                    _ => {}
                },
                _ => {}
            }
            ControlFlow::Continue(())
        });
        Some(Self {
            shape: statement.to_string(),
            bounds,
        })
    }

    /// The evaluation time at which this planned query is `request`, a
    /// query received at `now_ms`: the time that puts each of this query's
    /// bounds on the request's. `None` when the two differ in anything
    /// but their windows' time, or the request's bounds are not this
    /// query's shifted by one time. A planned query without a bound that
    /// reads `now()` is evaluated at `now_ms`.
    pub(crate) fn evaluation_time_ms(&self, request: &Self, now_ms: i64) -> Option<i64> {
        if self.shape != request.shape || self.bounds.len() != request.bounds.len() {
            return None;
        }
        let mut evaluation_ms = None;
        for (planned, requested) in self.bounds.iter().zip(&request.bounds) {
            let requested_ms = match *requested {
                TimeBound::FromNow(offset_ms) => now_ms.checked_add(offset_ms)?,
                TimeBound::At(at_ms) => at_ms,
            };
            match *planned {
                TimeBound::FromNow(offset_ms) => {
                    let at_ms = requested_ms.checked_sub(offset_ms)?;
                    if *evaluation_ms.get_or_insert(at_ms) != at_ms {
                        return None;
                    }
                }
                TimeBound::At(at_ms) if at_ms == requested_ms => {}
                TimeBound::At(_) => return None,
            }
        }
        Some(evaluation_ms.unwrap_or(now_ms))
    }
}

/// Whether `expr` names a column.
fn is_column(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
}

/// The time `expr` states, or `None` when it states none.
fn time_bound(expr: &Expr) -> Option<TimeBound> {
    match expr {
        Expr::Nested(inner) => time_bound(inner),
        Expr::Function(function)
            if matches!(function.args, FunctionArguments::None)
                || matches!(&function.args, FunctionArguments::List(list) if list.args.is_empty()) =>
        {
            let name = function.name.to_string().to_ascii_lowercase();
            matches!(name.as_str(), "now" | "current_timestamp").then_some(TimeBound::FromNow(0))
        }
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_lowercase();
            if !matches!(name.as_str(), "dateadd" | "date_add") {
                return None;
            }
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            let [unit, count, time] = list.args.as_slice() else {
                return None;
            };
            let unit_ms = match unnamed(unit)? {
                Expr::Identifier(ident) => unit_ms(&ident.value)?,
                Expr::Value(value) => match &value.value {
                    Value::SingleQuotedString(unit) => unit_ms(unit)?,
                    _ => return None,
                },
                _ => return None,
            };
            shifted(
                time_bound(unnamed(time)?)?,
                integer(unnamed(count)?)?.checked_mul(unit_ms)?,
            )
        }
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::Plus | BinaryOperator::Minus),
            right,
        } => {
            let Expr::Interval(interval) = right.as_ref() else {
                return None;
            };
            let interval_ms = interval_ms(interval)?;
            let interval_ms = match op {
                BinaryOperator::Minus => interval_ms.checked_neg()?,
                _ => interval_ms,
            };
            shifted(time_bound(left)?, interval_ms)
        }
        Expr::Cast { expr, .. } => time_bound(expr),
        Expr::TypedString(typed) => match &typed.value.value {
            Value::SingleQuotedString(text) => datetime_ms(text).map(TimeBound::At),
            _ => None,
        },
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => datetime_ms(text).map(TimeBound::At),
            _ => None,
        },
        _ => None,
    }
}

/// `bound` moved by `by_ms`.
fn shifted(bound: TimeBound, by_ms: i64) -> Option<TimeBound> {
    Some(match bound {
        TimeBound::FromNow(offset_ms) => TimeBound::FromNow(offset_ms.checked_add(by_ms)?),
        TimeBound::At(at_ms) => TimeBound::At(at_ms.checked_add(by_ms)?),
    })
}

/// The expression of an unnamed function argument.
fn unnamed(arg: &FunctionArg) -> Option<&Expr> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
        _ => None,
    }
}

/// An integer literal, possibly negated.
fn integer(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => integer(expr)?.checked_neg(),
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// The length in ms of one `unit`: a second, minute, hour or day, as
/// `DATEADD` and `INTERVAL` name them. `m` is not one: it is a minute in
/// some dialects and a month in others.
fn unit_ms(unit: &str) -> Option<i64> {
    match unit.to_ascii_lowercase().as_str() {
        "s" | "ss" | "second" | "seconds" => Some(1_000),
        "mi" | "n" | "minute" | "minutes" => Some(60_000),
        "h" | "hh" | "hour" | "hours" => Some(3_600_000),
        "d" | "dd" | "day" | "days" => Some(86_400_000),
        _ => None,
    }
}

/// The length in ms of `INTERVAL '10 seconds'`, `INTERVAL '10' SECOND` or
/// `INTERVAL 10 SECOND`.
fn interval_ms(interval: &Interval) -> Option<i64> {
    if interval.last_field.is_some() {
        return None;
    }
    let (count, unit) = match interval.value.as_ref() {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => {
                let mut words = text.split_whitespace();
                let count = words.next()?.to_string();
                let unit = words.next().map(str::to_string);
                // `'1 minute 30 seconds'`: one count and unit only.
                if words.next().is_some() {
                    return None;
                }
                (count, unit)
            }
            Value::Number(count, _) => (count.clone(), None),
            _ => return None,
        },
        _ => return None,
    };
    let unit_ms = match (unit, &interval.leading_field) {
        (Some(unit), None) => unit_ms(&unit)?,
        (None, Some(field)) => match field {
            DateTimeField::Second | DateTimeField::Seconds => 1_000,
            DateTimeField::Minute | DateTimeField::Minutes => 60_000,
            DateTimeField::Hour | DateTimeField::Hours => 3_600_000,
            DateTimeField::Day | DateTimeField::Days => 86_400_000,
            _ => return None,
        },
        _ => return None,
    };
    count.parse::<i64>().ok()?.checked_mul(unit_ms)
}

/// A datetime string, `YYYY-MM-DD HH:MM:SS[.fff]` (or with a `T`), or a
/// date, in UTC, as ms since the epoch.
fn datetime_ms(text: &str) -> Option<i64> {
    use chrono::{NaiveDate, NaiveDateTime};
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
        .or_else(|| {
            NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .ok()?
                .and_hms_opt(0, 0, 0)
        })
        .map(|datetime| datetime.and_utc().timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2025-10-01 00:00:10 UTC.
    const AT_MS: i64 = 1_759_276_810_000;

    fn evaluation_time(planned: &str, request: &str, now_ms: i64) -> Option<i64> {
        let planned = WindowedSql::parse(planned).expect("planned query parses");
        let request = WindowedSql::parse(request).expect("request parses");
        planned.evaluation_time_ms(&request, now_ms)
    }

    /// From ASAPQuery's `test_temporal_query_matches_now_template`: a
    /// request with absolute times is the `NOW()` query evaluated at its
    /// window's end, written with `DATEADD`, an `INTERVAL` or half-open.
    #[test]
    fn an_absolute_window_is_the_now_query_at_its_end() {
        let planned = "SELECT L1, SUM(value) FROM cpu_usage \
            WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW() GROUP BY L1";
        for request in [
            "SELECT L1, SUM(value) FROM cpu_usage WHERE time BETWEEN \
             DATEADD(s, -10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' GROUP BY L1",
            "SELECT L1, SUM(value)  FROM cpu_usage WHERE time BETWEEN \
             '2025-10-01 00:00:00' AND '2025-10-01T00:00:10' GROUP BY L1",
            "SELECT L1, SUM(value) FROM cpu_usage WHERE time BETWEEN \
             toDateTime('2025-10-01 00:00:10') - INTERVAL 10 SECOND AND '2025-10-01 00:00:10' GROUP BY L1",
        ] {
            let got = evaluation_time(planned, request, 0);
            // `toDateTime(...)` is not a time this matcher reads.
            let expected = (!request.contains("toDateTime")).then_some(AT_MS);
            assert_eq!(got, expected, "{request}");
        }
        let planned = "SELECT SUM(value) FROM cpu_usage \
            WHERE time >= now() - INTERVAL 10 SECOND AND time < now()";
        let request = "SELECT SUM(value) FROM cpu_usage \
            WHERE time >= DATEADD(s, -10, '2025-10-01 00:00:10') AND time < '2025-10-01 00:00:10'";
        assert_eq!(evaluation_time(planned, request, 0), Some(AT_MS));
    }

    /// The planned text itself is the query evaluated now; a request with
    /// another window length, another grouping or another value is not
    /// the planned query.
    #[test]
    fn only_the_windows_time_may_differ() {
        let planned = "SELECT L1, SUM(value) FROM cpu_usage \
            WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW() GROUP BY L1";
        assert_eq!(evaluation_time(planned, planned, 42), Some(42));
        for request in [
            "SELECT L1, SUM(value) FROM cpu_usage WHERE time BETWEEN \
             DATEADD(s, -20, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' GROUP BY L1",
            "SELECT L2, SUM(value) FROM cpu_usage WHERE time BETWEEN \
             DATEADD(s, -10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' GROUP BY L2",
            "SELECT L1, SUM(value) FROM cpu_usage WHERE L1 = 'a' AND time BETWEEN \
             DATEADD(s, -10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' GROUP BY L1",
        ] {
            assert_eq!(evaluation_time(planned, request, 0), None, "{request}");
        }
        // A query without a time bound is evaluated when it is received.
        let unbounded = "SELECT L1, SUM(value) FROM cpu_usage GROUP BY L1";
        assert_eq!(evaluation_time(unbounded, unbounded, 7), Some(7));
    }

    /// A planned absolute bound matches only the same time; a label value
    /// compared with a column is no time bound.
    #[test]
    fn absolute_planned_bounds_and_label_values() {
        let planned = "SELECT COUNT(value) FROM cpu_usage \
            WHERE time > '2025-10-01 00:00:00' AND time <= now()";
        let request = "SELECT COUNT(value) FROM cpu_usage \
            WHERE time > '2025-10-01 00:00:00' AND time <= '2025-10-01 00:00:10'";
        assert_eq!(evaluation_time(planned, request, 0), Some(AT_MS));
        let moved = "SELECT COUNT(value) FROM cpu_usage \
            WHERE time > '2025-10-01 00:00:01' AND time <= '2025-10-01 00:00:10'";
        assert_eq!(evaluation_time(planned, moved, 0), None);
        let labels = WindowedSql::parse("SELECT COUNT(value) FROM t WHERE L1 >= 'b'").unwrap();
        assert!(labels.bounds.is_empty());
    }

    /// An interval of more than one unit is no length this matcher reads:
    /// `'1 minute 30 seconds'` is not read as its first minute.
    #[test]
    fn an_interval_of_two_units_is_not_read_as_its_first() {
        let interval = |text: &str| Interval {
            value: Box::new(Expr::value(Value::SingleQuotedString(text.into()))),
            leading_field: None,
            leading_precision: None,
            last_field: None,
            fractional_seconds_precision: None,
        };
        assert_eq!(interval_ms(&interval("1 minute")), Some(60_000));
        assert_eq!(interval_ms(&interval("1 minute 30 seconds")), None);
    }
}
