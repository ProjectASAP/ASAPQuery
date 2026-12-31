//! The sign of a column's values ([`ValueSign`]): the planner derives it
//! per memo group, the data workload declares it per source column, and the
//! data plane checks ingested values against the declared signs.

/// The sign of one column's values, a group property derived from the
/// input groups like lineage (concepts doc, section 3, "Value sign"); a
/// `Scan`'s are declared per column in the data workload's source facts.
/// Error contracts that hold only for values of one sign read it.
///
/// A sign is the IEEE 754 sign bit, so `-0.0` is `NonPositive` and `+0.0`
/// `NonNegative`; with it the rules are exact: a product or quotient has
/// the XOR of its operands' sign bits, a sum of two values with one sign
/// bit keeps it, a negation flips it and `abs` clears it. An integer has
/// no negative zero: its 0 counts as `+0.0`, so a `NonPositive` integer
/// column holds no 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueSign {
    /// Every non-NaN value has its sign bit clear (`+0.0`, positive,
    /// `+inf`).
    NonNegative,
    /// Every non-NaN value has its sign bit set (`-0.0`, negative, `-inf`).
    NonPositive,
    /// Neither is known.
    Unknown,
}

impl ValueSign {
    /// Whether every value has one sign (`NonNegative` or `NonPositive`):
    /// then a relative error ε on each value is at most ε on their sum, and
    /// DDSketch's relative bound on a quantile holds.
    pub fn is_one_sign(self) -> bool {
        matches!(self, Self::NonNegative | Self::NonPositive)
    }
}
