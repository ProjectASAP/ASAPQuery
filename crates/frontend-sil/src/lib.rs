//! SIL (Structured Intent Language) frontend: parse and check an intent.
//!
//! An intent is a set of SQL queries planned together; a query's result
//! columns may bind variables (`q1: ($Y, _) := SELECT host, …`) that later
//! queries read as holes in constant positions (`host IN $Y`,
//! `bytes > $T`). A query reading no variable runs on its own clock
//! (`q3 EVERY 60s:`, the intent's `EVERY` being the default); a query
//! reading a variable runs in its upstreams' rounds, when their results
//! bind non-empty sets (its `WITH RATE p` estimates how often, for
//! planning). [`parse_intents`] parses and checks a program; the planner
//! facade (`asap_planner::intent`) lowers each query to its text with
//! placeholder literals ([`IntentQuery::text_with_placeholders`]) and plans
//! the result as an ordinary `PlanningWorkload`.
//!
//! A query written `PROMQL <text>` is PromQL; a program's queries are all
//! SQL or all PromQL. A PromQL query reads a variable only as a label
//! value set (`{host=~"$H"}`), and takes a weighted choice only as a
//! duration (`[{5m: 0.6, 1h: 0.4}]`; after `offset` it parses and plans,
//! and becomes a hole once the offset is a slot, #1609). `{host=~"$H"}` is
//! exact membership of `host`'s value in `$H`'s rows, not a regex:
//!
//! ```text
//! q1 EVERY 10s: ($H) := KEYS ~100 PROMQL topk(100, sum by (host) (rate(requests_total[5m])))
//!     REQUIRE EXACT;
//! q2: PROMQL sum by (user) (rate(logins_total{host=~"$H"}[{5m: 0.6, 1h: 0.4}])) REQUIRE EXACT;
//! ```
//!
//! ```text
//! INTENT triage;
//! q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows
//!     WHERE ts > $now - INTERVAL '1 hour' GROUP BY host HAVING count(*) > 1000
//!     ORDER BY c DESC LIMIT 10
//!     REQUIRE ERROR rank <= 0.01 DELTA 0.05, LATENCY <= 50ms;
//! q2: WITH RATE 0.1 SELECT user, count(*) FROM auth
//!     WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user
//!     REQUIRE EXACT, LATENCY <= 100ms;
//! q3 EVERY 60s: SELECT host, count(*) FROM flows
//!     WHERE ts > $now - INTERVAL '1 hour' GROUP BY host REQUIRE EXACT;
//! GROUP (q1, q2) LATENCY <= 150ms;
//! ```
//!
//! A weighted choice `{alternative: p, …}` in a query's text (an
//! uncertain operator or constant, its distribution mined from history)
//! makes the query one alternative query per alternative
//! ([`ExclusiveChoice`]), at most one asked per round:
//!
//! ```text
//! q4: SELECT host, {count: 0.4, approx_distinct: 0.6}(dst) FROM flows GROUP BY host
//!     REQUIRE ERROR rel <= 0.05 DELTA 0.01;
//! q5: SELECT approx_percentile_cont(bytes, {0.5: 0.3, 0.99: 0.7}) FROM flows REQUIRE EXACT;
//! q6: SELECT {region: 0.5, (region, service): 0.5}, sum(bytes) FROM flows
//!     WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4}
//!     GROUP BY {region: 0.5, (region, service): 0.5} REQUIRE EXACT;
//! ```
//!
//! A choice read by several queries is declared once in the intent and
//! read by name; in a round every reader takes the same alternative
//! (`q1#0` with `q3#0`):
//!
//! ```text
//! $W := {5m: 0.6, 1h: 0.4};
//! q1 EVERY 10s: ($U) := KEYS ~100 SELECT user, count(*) AS c FROM flows
//!     WHERE ts > $now - $W GROUP BY user ORDER BY c DESC LIMIT 100 REQUIRE EXACT;
//! q3: SELECT host, count(*) AS c FROM flows WHERE user IN $U AND ts > $now - $W
//!     GROUP BY host REQUIRE EXACT;
//! ```
//!
//! Choices are the structural free variables (aggregate, quantile level,
//! window range, grouping keys over a declared set); one written twice
//! with the same text (the grouping keys in SELECT and GROUP BY) is one
//! variable.

use std::collections::BTreeMap;

mod lex;
mod parse;

use asap_types::accuracy::AccuracyTarget;
use asap_types::workload::QueryLanguage;
use serde::{Deserialize, Serialize};

/// One intent: its queries in round order and its group latency bounds.
#[derive(Debug, Clone, PartialEq)]
pub struct Intent {
    /// The name after `INTENT`.
    pub name: String,
    /// `INTENT name EVERY d`: the interval of an independent query that
    /// gives none of its own, in milliseconds; `None` when not given.
    pub round_interval_ms: Option<u64>,
    /// The queries in the order a round runs them: a topological order of
    /// their dependencies, ties in source order.
    pub queries: Vec<IntentQuery>,
    /// `GROUP (…) LATENCY <= d` statements, in source order.
    pub group_latency_bounds: Vec<IntentGroupLatencyBound>,
    /// `$W := {5m: 0.6, 1h: 0.4};` statements, in source order: each named
    /// choice's variable (without `$`) and its alternatives, each value's
    /// text as written and its probability. Every query reading `$W` takes
    /// the same alternative in a round.
    pub declared_choices: Vec<(String, Vec<(String, f64)>)>,
}

/// One query of an intent.
#[derive(Debug, Clone, PartialEq)]
pub struct IntentQuery {
    /// Its id (`q1`), unique in the program.
    pub query_id: String,
    /// The interval of the clock it runs on, in milliseconds (rounds at
    /// its multiples, phase 0): its own `EVERY` or the intent's for an
    /// independent query (one reading no variable); its upstreams' for a
    /// dependent one.
    pub round_interval_ms: u64,
    /// The variable each result column binds, by position; `None` for `_`.
    /// Empty when the query binds nothing.
    pub output_variables: Vec<Option<String>>,
    /// The language of its text: SQL, or PromQL when written
    /// `PROMQL <text>`.
    pub language: QueryLanguage,
    /// The query text as written (SQL, or PromQL after `PROMQL`), holes
    /// (`$Y`, `$now`, `"$H"`) included.
    pub text_template: String,
    /// Each hole reading a variable, in text order (`$now` is not one).
    pub holes: Vec<Hole>,
    /// `REQUIRE EXACT` or `REQUIRE ERROR m <= ε [DELTA δ]`.
    pub accuracy: AccuracyTarget,
    /// `LATENCY <= d`, in milliseconds; `None` when not given.
    pub max_latency_ms: Option<f64>,
    /// `WITH RATE p` (dependent queries only): the estimated chance, in
    /// (0, 1], that its upstreams' results trigger it (bind non-empty sets)
    /// in a round they ran; 1 when not given. A planning input only: a data
    /// plane runs the query whenever its bindings are non-empty.
    pub trigger_rate: f64,
    /// `KEYS ~n`: the result rows per round the user declares, used only
    /// when the planner cannot bound them.
    pub declared_result_rows: Option<u64>,
    /// The choice this query is one alternative of, when its text holds
    /// a weighted choice (`{count: 0.4, approx_distinct: 0.6}(dst)`);
    /// `None` for a query without one.
    pub exclusive_choice: Option<ExclusiveChoice>,
}

/// Which alternative of a weighted choice a query is. A query written with
/// choices (`q1: SELECT {count: 0.4, approx_distinct: 0.6}(dst) …`) is
/// one query per combination of their alternatives (`q1#0`, `q1#1`), the
/// choices replaced by the alternatives' text: in each round at most one
/// of them is asked, each with its probability.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExclusiveChoice {
    /// The id of the query as written (`q1`): its alternatives are
    /// `q1#0`, `q1#1`. For a choice written in place it is also the
    /// choice's name; a named choice is named by `choice_variable`.
    pub choice_query_id: String,
    /// The named choice (`W` of `$W := {…}`) whose alternative this query
    /// takes, shared with every other query reading it; `None` for a
    /// choice written in place, the query's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice_variable: Option<String>,
    /// Its position among the choice's alternatives asked with a positive
    /// probability (its id is `{choice_query_id}#{alternative_index}`).
    pub alternative_index: usize,
    /// The chance it is the alternative asked in a round, in (0, 1]: the
    /// product of the probabilities of the alternatives it takes, one per
    /// in-place choice in the text, or the named choice's declared one.
    /// Per choice, the probabilities of its distinct alternatives add to at
    /// most 1 (the readers of one named alternative share one).
    pub probability: f64,
}

/// One hole of a query's text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hole {
    /// The variable it reads, without `$`.
    pub variable: String,
    /// Where it stands.
    pub position: HolePosition,
    /// Its byte range in `text_template` (`$Y`).
    pub byte_range: std::ops::Range<usize>,
}

/// Where a hole stands in its query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HolePosition {
    /// `col IN $Y` (SQL) or `{col=~"$Y"}` (PromQL): a set of values, of
    /// which `col`'s must be one (exact membership; in PromQL not a regex).
    InList,
    /// One operand of a comparison (`bytes > $T`): exactly one value.
    Comparison,
}

/// `GROUP (q1, q2) LATENCY <= 15ms`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntentGroupLatencyBound {
    /// The queries of the group, as written.
    pub query_ids: Vec<String>,
    /// The bound on the sum of their latencies in one round, in ms.
    pub max_latency_ms: f64,
}

/// Why a SIL program is rejected: bad input, except
/// [`SilError::ClientParameterNotSupported`] (not supported).
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SilError {
    /// The text does not follow the grammar.
    #[error("SIL syntax error at byte {offset}: {message}")]
    Syntax { offset: usize, message: String },
    /// The queries' dependencies form a cycle.
    #[error("intent {intent}: queries {queries:?} depend on each other in a cycle")]
    Cycle {
        intent: String,
        queries: Vec<String>,
    },
    /// A hole reads a variable no query binds where it may hold several
    /// values (`host IN $Z`); in a comparison the asker binds it.
    #[error("query {query_id} reads ${variable}, which no query binds")]
    UnboundVariable { query_id: String, variable: String },
    /// Two binders of one variable.
    #[error("${variable} is bound by both {first} and {second}")]
    VariableBoundTwice {
        variable: String,
        first: String,
        second: String,
    },
    /// A hole outside `IN $x` or a comparison operand (SQL), or outside a
    /// label value set `=~"$x"` (PromQL).
    #[error("query {query_id}: ${variable} is not in a constant position (IN list, comparison or PromQL label value set)")]
    HoleInNonConstantPosition { query_id: String, variable: String },
    /// A `PARAM` declaration: a hole is bound by a query's output, or by
    /// the asker when no query binds it.
    #[error("client parameters are not supported (PARAM ${variable}); a hole is bound by a query's output or by the asker")]
    ClientParameterNotSupported { variable: String },
    /// A binder named `$now`.
    #[error("query {query_id} binds the built-in ${variable}")]
    ReservedVariable { query_id: String, variable: String },
    /// A rate outside (0, 1] or on a query reading no variable, or `WHEN`
    /// (not supported: the trigger is the upstream's result).
    #[error("query {query_id}: {message}")]
    InvalidTrigger { query_id: String, message: String },
    /// An independent query without an interval, a dependent query with
    /// one, or a dependent query whose upstreams run on different intervals.
    #[error("query {query_id}: {message}")]
    InvalidInterval { query_id: String, message: String },
    /// A group naming an unknown query or one query twice, an empty
    /// group, or a bad bound.
    #[error("GROUP: {message}")]
    InvalidGroup { message: String },
    /// Two queries with one id.
    #[error("query id {query_id} is used twice")]
    DuplicateQueryId { query_id: String },
    /// Bad input: a named choice `$variable := {…}` declared twice, with a
    /// probability outside [0, 1], probabilities adding to more than 1 or
    /// all 0, or values not all durations or all numbers.
    #[error("$${variable} := {{…}}: {message}")]
    InvalidChoiceDeclaration { variable: String, message: String },
    /// A weighted choice whose probabilities are outside [0, 1], add to
    /// more than 1 or are all 0, one written in place in a query that binds
    /// variables, or one whose alternatives read different variables; a
    /// named choice in a row position (`host IN $W`), read with another
    /// choice in one query, or a reader of a variable bound under a named
    /// choice that does not read that choice.
    #[error("query {query_id}: {message}")]
    InvalidChoice { query_id: String, message: String },
}

/// Parse and check a SIL program: one or more intents.
pub fn parse_intents(text: &str) -> Result<Vec<Intent>, SilError> {
    parse::parse_program(text)
}

/// `sql` without its top-level `ORDER BY …` and `LIMIT …` (the clauses that
/// end a SELECT): the same rows unranked. The planner reads a binder's
/// select aliases from it, which a top-k plan of the ranked query drops.
pub fn sql_without_order_by_and_limit(sql: &str) -> String {
    parse::without_order_by_and_limit(sql)
}

impl IntentQuery {
    /// The query's text with `$now` as `now()`, each `IN $x` hole as
    /// `IN (v, …)` and each comparison hole as its one value, the values
    /// being SQL literal texts from `placeholders[x]`. In PromQL, a label
    /// value set `"$x"` is the regex `"v|…"` of the values as they are,
    /// unescaped: for the planner's sentinel values only (`__sil_H_0`, no
    /// regex metacharacter), until the planner plans the holes themselves
    /// (#1610).
    pub fn text_with_placeholders(&self, placeholders: &BTreeMap<String, Vec<String>>) -> String {
        parse::substitute(&self.text_template, &self.holes, |hole| {
            let values = placeholders
                .get(&hole.variable)
                .unwrap_or_else(|| panic!("no placeholders for ${}", hole.variable));
            match (&self.language, hole.position) {
                (QueryLanguage::PromQL, _) => format!("\"{}\"", values.join("|")),
                (_, HolePosition::InList) => format!("({})", values.join(", ")),
                (_, HolePosition::Comparison) => values[0].clone(),
            }
        })
    }

    /// The query's text with `$now` as `now()` and each hole as a query
    /// parameter, numbered from 1 in text order, as in a prepared
    /// statement: `col IN $x` as `col IN ($n)`, a comparison hole as `$n`,
    /// a PromQL label value set `"$x"` as `"$n"`. Also returns the variable
    /// each parameter reads: `$n` reads the `n - 1`th.
    /// `host IN $H AND n > $theta` is `host IN ($1) AND n > $2` with
    /// `["H", "theta"]`.
    pub fn text_with_query_parameters(&self) -> (String, Vec<String>) {
        let mut variables = Vec::new();
        let query_text = parse::substitute(&self.text_template, &self.holes, |hole| {
            variables.push(hole.variable.clone());
            let parameter = format!("${}", variables.len());
            match (&self.language, hole.position) {
                (QueryLanguage::PromQL, _) => format!("\"{parameter}\""),
                (_, HolePosition::InList) => format!("({parameter})"),
                (_, HolePosition::Comparison) => parameter,
            }
        });
        (query_text, variables)
    }

    /// The query's lightcone (`col IN $x` dropped, `col` added to the keys,
    /// HAVING/ORDER BY/LIMIT dropped), or `None` when it does not have
    /// exactly one IN-list hole on a plain column or is not SQL; see the
    /// planner's `IntentPlanningMode::IntentFull`.
    pub fn lightcone_sql(&self) -> Option<String> {
        if self.language == QueryLanguage::PromQL {
            return None;
        }
        parse::lightcone(&self.text_template, &self.holes)
    }

    /// The output name of each result column, by select-list position:
    /// its alias or its column name; `None` for an unnamed expression. A
    /// binder's column is found by this name in the plan's result, whose
    /// columns a planner may reorder (a top-k returns its value first).
    pub fn result_column_names(&self) -> Vec<Option<String>> {
        parse::result_column_names(&self.text_template)
    }

    /// The variables its holes read, each once, in text order.
    pub fn input_variables(&self) -> Vec<&str> {
        let mut seen = Vec::new();
        for hole in &self.holes {
            if !seen.contains(&hole.variable.as_str()) {
                seen.push(hole.variable.as_str());
            }
        }
        seen
    }
}
