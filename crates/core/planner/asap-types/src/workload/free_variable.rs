//! The free variables a workload declares: each free variable's domain, known at planning
//! time, and who binds it. The IR names a free variable only by its [`FreeVariableId`]; its
//! domain is declared here, once.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::ir::operator::arguments::Reduction;
use crate::ir::operator::AggIntent;
use crate::ir::schema::Schema;
use crate::ir::FreeVariableId;

/// One entry of the workload's free variable table: a free variable several queries may read.
///
/// Example: `host IN $Y` in intent `triage`, `$Y` bound by query 0's
/// top 3 hosts: `{ id: "triage.Y", domain: Relation { schema: [host Utf8],
/// max_rows: 3, expected_rows: None }, bound_by:
/// Upstream { query_index: 0, output_positions: [1] } }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FreeVariable {
    pub id: FreeVariableId,
    pub domain: FreeVariableDomain,
    pub bound_by: FreeVariableSource,
}

/// The values a free variable may hold.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FreeVariableDomain {
    /// A row free variable: a set of distinct rows of `schema` (every column
    /// non-null: the binder drops NULLs and duplicates, as SQL's `IN`
    /// reads a set), at most `max_rows` rows per binding. `host IN $Y`,
    /// `(host, port) IN $Y`, `bytes > $T` (one row). Example: q1's top 3
    /// `(host, user)` pairs binding `host` give at most 3 distinct hosts,
    /// each once.
    Relation {
        schema: Schema,
        max_rows: u64,
        /// The rows a binding is expected to hold, which the cost model
        /// reads: one for a free variable the asker binds, the binder's `KEYS ~n` in
        /// SIL, at most `max_rows`; `None` (the cost model reads `max_rows`)
        /// without `KEYS`.
        expected_rows: Option<u64>,
        /// Whether the bound rows are the heaviest values of the binding
        /// column by row count: its upstream is a count-ranked top-k
        /// grouped by that one column over every row of its source in the
        /// window (`ORDER BY count(*) DESC LIMIT k … GROUP BY host`). A
        /// semi-join on them keeps the heaviest values' share of the rows
        /// under the column's declared skew. Default false; omitted from
        /// JSON when false.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        holds_heaviest_values: bool,
    },
    /// An operator free variable: finitely many values, each with the probability
    /// that the asker picks it. Window ranges, quantile levels, top-k sizes.
    Choice { alternatives: Vec<WeightedValue> },
}

/// One alternative of a [`FreeVariableDomain::Choice`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WeightedValue {
    pub value: FreeVariableValue,
    /// In (0, 1]; a choice's probabilities add to 1.
    pub probability: f64,
}

/// A value an operator free variable may take, typed by the `Slot` it fills.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FreeVariableValue {
    /// `TimeRange.range`.
    WindowRange(Duration),
    /// `Aggregate.reduction`.
    Reduction(Reduction),
    /// One of `Aggregate.measures`.
    Measure(AggIntent),
    /// `Quantile.q`.
    QuantileLevel(f64),
    /// `TopK.k` or `Limit.n`.
    RowCount(usize),
}

/// Who binds a free variable, and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FreeVariableSource {
    /// Each round, from the result of query `query_index`
    /// (`QueryWorkload::entries` order, before the reader), the columns
    /// at `output_positions` of its plan root's output: their distinct
    /// non-null rows (the binder dedupes them).
    Upstream {
        query_index: usize,
        output_positions: Vec<usize>,
    },
    /// Each time the query is asked, by the asker: a SIL weighted choice,
    /// or a variable no query binds, compared with one value.
    Asker,
}
