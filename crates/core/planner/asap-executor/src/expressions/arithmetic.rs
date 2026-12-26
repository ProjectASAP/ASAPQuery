//! Float64 arithmetic shared by ASAP execution engines.
//! Preserve IEEE non-finite results; callers own their output policies.

pub fn evaluate_float64_arithmetic(
    operator: &planner_types::ir::scalar::ArithmeticOpKind,
    left: f64,
    right: f64,
) -> f64 {
    use planner_types::ir::scalar::ArithmeticOpKind::*;
    match operator {
        Add => left + right,
        Sub => left - right,
        Mul => left * right,
        Div => left / right,
        Mod => left % right,
        Pow => left.powf(right),
        Atan2 => left.atan2(right),
    }
}

/// Execute the Planner binary contract after a deployment has resolved matching rows.
pub fn evaluate_binary(
    operator: &crate::expressions::binary::BinaryOperator,
    left: f64,
    right: f64,
) -> Result<crate::values::Value, crate::Error> {
    use crate::expressions::binary::BinaryOpKind;
    use crate::{values::Value, Error};
    use planner_types::ir::scalar::ArithmeticOpKind;
    let invalid =
        || Error::Invalid("unsupported binary operation or invalid checked-division domain".into());
    if operator.vector_match.is_some() {
        return Err(invalid());
    }
    if operator.checked_relative_division || operator.checked_finite_division {
        let division = operator.kind == BinaryOpKind::Arithmetic(ArithmeticOpKind::Div);
        if !division || !left.is_finite() || !right.is_finite() || right == 0. {
            // A NaN sum over a nonzero count is PromQL's mean too: a NaN
            // sample, or +Inf and -Inf samples, make both NaN. (A finite
            // sum that overflows and then meets the opposite infinity is
            // also NaN, where Prometheus' incremental mean is that
            // infinity.)
            if operator.checked_finite_division
                && division
                && left.is_nan()
                && right.is_finite()
                && right != 0.
            {
                return Ok(Value::Float64(left));
            }
            return Err(invalid());
        }
        let value = left / right;
        if !value.is_finite() || (operator.checked_relative_division && !value.is_normal()) {
            return Err(invalid());
        }
        return Ok(Value::Float64(value));
    }
    Ok(match operator.kind {
        BinaryOpKind::Arithmetic(ref op) => {
            Value::Float64(evaluate_float64_arithmetic(op, left, right))
        }
        BinaryOpKind::Compare(ref op) => Value::Bool(compare(op, left, right).ok_or_else(invalid)?),
        BinaryOpKind::CompareBool(ref op) => {
            Value::Float64(if compare(op, left, right).ok_or_else(invalid)? {
                1.
            } else {
                0.
            })
        }
        _ => return Err(invalid()),
    })
}

/// IEEE comparison, as Go's: NaN is unequal to everything, itself included.
fn compare(op: &planner_types::ir::scalar::CompareOpKind, left: f64, right: f64) -> Option<bool> {
    use planner_types::ir::scalar::CompareOpKind;
    Some(match op {
        CompareOpKind::Eq => left == right,
        CompareOpKind::Ne => left != right,
        CompareOpKind::Lt => left < right,
        CompareOpKind::Le => left <= right,
        CompareOpKind::Gt => left > right,
        CompareOpKind::Ge => left >= right,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::binary::{BinaryOpKind, BinaryOperator};
    use crate::values::Value;
    use planner_types::ir::scalar::ArithmeticOpKind;

    // A mean read as sum / count (`checked_finite_division`) answers NaN for
    // a NaN sum, as Prometheus' `avg_over_time` and `avg` do over a NaN
    // sample, and still refuses an infinite sum, which may be an overflow
    // where Prometheus' incremental mean stays finite, and a zero count.
    #[test]
    fn checked_finite_division_reads_a_nan_sum_as_a_nan_mean() {
        let mean = BinaryOperator {
            kind: BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
            vector_match: None,
            checked_relative_division: false,
            checked_finite_division: true,
        };
        assert!(
            matches!(evaluate_binary(&mean, f64::NAN, 3.), Ok(Value::Float64(v)) if v.is_nan())
        );
        assert!(matches!(evaluate_binary(&mean, 6., 3.), Ok(Value::Float64(v)) if v == 2.));
        for (sum, count) in [(f64::INFINITY, 3.), (f64::NAN, 0.), (6., 0.)] {
            assert!(
                evaluate_binary(&mean, sum, count).is_err(),
                "{sum} / {count}"
            );
        }
        // The relative-value certificate still needs finite operands.
        let relative = BinaryOperator {
            checked_relative_division: true,
            checked_finite_division: false,
            ..mean
        };
        assert!(evaluate_binary(&relative, f64::NAN, 3.).is_err());
    }
}
