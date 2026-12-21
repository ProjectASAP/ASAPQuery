//! A PromQL query's normal form: its text once parsed and printed back with
//! what does not change its meaning made uniform, so two queries written
//! differently but asking the same thing compare equal.
//!
//! - Grouping and matching label lists (`by`, `without`, `on`, `ignoring`)
//!   are sorted: `sum by (job, instance)` is `sum by (instance, job)`.
//! - Durations are printed in Prometheus' units: `[60m]`, `[3600s]` and
//!   `[1h]` are `[1h]`.
//! - Numbers are their `f64`: `2` and `2.0` are `2`.
//! - Parentheses are only those a binary operand needs: `(a) / (b)` is
//!   `a / b`, `(a - 1) * 2` stays.
//! - Spacing is the printer's.

use promql_parser::parser::{self, Expr, LabelModifier, ParenExpr};

/// `query`'s normal form; `None` when it does not parse.
pub fn promql_normal_form(query: &str) -> Option<String> {
    parser::parse(query)
        .ok()
        .map(|expr| normalize(expr).to_string())
}

fn normalize(expr: Expr) -> Expr {
    match expr {
        Expr::Paren(paren) => normalize(*paren.expr),
        Expr::Aggregate(mut aggregate) => {
            aggregate.expr = Box::new(normalize(*aggregate.expr));
            aggregate.param = aggregate.param.map(|param| Box::new(normalize(*param)));
            if let Some(modifier) = &mut aggregate.modifier {
                sort_labels(modifier);
            }
            Expr::Aggregate(aggregate)
        }
        Expr::Binary(mut binary) => {
            binary.lhs = Box::new(operand(normalize(*binary.lhs)));
            binary.rhs = Box::new(operand(normalize(*binary.rhs)));
            if let Some(matching) = binary
                .modifier
                .as_mut()
                .and_then(|modifier| modifier.matching.as_mut())
            {
                sort_labels(matching);
            }
            Expr::Binary(binary)
        }
        Expr::Unary(mut unary) => {
            unary.expr = Box::new(operand(normalize(*unary.expr)));
            Expr::Unary(unary)
        }
        Expr::Call(mut call) => {
            call.args.args = call
                .args
                .args
                .into_iter()
                .map(|arg| Box::new(normalize(*arg)))
                .collect();
            Expr::Call(call)
        }
        other => other,
    }
}

/// A binary expression as an operand, in parentheses: the printer adds
/// none, and precedence would otherwise change its meaning.
fn operand(expr: Expr) -> Expr {
    match expr {
        Expr::Binary(_) => Expr::Paren(ParenExpr {
            expr: Box::new(expr),
        }),
        other => other,
    }
}

fn sort_labels(modifier: &mut LabelModifier) {
    let (LabelModifier::Include(labels) | LabelModifier::Exclude(labels)) = modifier;
    labels.labels.sort_unstable();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn same(a: &str, b: &str) {
        assert_eq!(promql_normal_form(a), promql_normal_form(b), "{a} vs {b}");
        assert!(promql_normal_form(a).is_some(), "{a}");
    }

    fn differ(a: &str, b: &str) {
        assert_ne!(promql_normal_form(a), promql_normal_form(b), "{a} vs {b}");
    }

    #[test]
    fn spelling_that_does_not_change_meaning_is_uniform() {
        same(
            "sum by (job, instance) (sum_over_time(data[60m]))",
            "sum by(instance,job)(sum_over_time(data[1h]))",
        );
        same(
            "sum(sum_over_time(data[3600000ms]))",
            "sum (sum_over_time(data[1h]))",
        );
        same("(sum(x)) / (2.0)", "sum(x) / 2");
        same(
            "avg by (job) ((sum by (job) (x)) - 1)",
            "avg by (job) (sum by (job) (x) - 1)",
        );
        same("a / on (job, instance) b", "a / on (instance, job) b");
        same(
            "topk by (b, a) (3, sum_over_time(x[90s]))",
            "topk by (a, b) (3, sum_over_time(x[1m30s]))",
        );
    }

    #[test]
    fn meaning_is_kept() {
        differ("(a - 1) * 2", "a - 1 * 2");
        differ("sum by (job) (x)", "sum without (job) (x)");
        differ("sum_over_time(x[1m])", "sum_over_time(x[2m])");
        differ("topk(3, x)", "topk(4, x)");
        assert_eq!(promql_normal_form("sum by ("), None);
    }
}
