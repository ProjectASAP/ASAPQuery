//! The grammar (statements end with `;`):
//!
//! ```text
//! intent  ::= INTENT name [ EVERY duration ]
//! query   ::= id [ EVERY duration ] ':' [ '(' binder (',' binder)* ')' ':=' ]
//!             [ WITH RATE number ] [ KEYS '~' integer ]
//!             [ PROMQL ] text REQUIRE accuracy [ ',' LATENCY '<=' duration ]
//!             -- text: SQL, or PromQL after PROMQL
//! choice_decl ::= '$' name ':=' '{' value ':' number (',' value ':' number)* '}'
//!             -- an intent-level choice: the asker picks one value per round,
//!             -- read as $name wherever a duration or number stands, by
//!             -- every query of the intent
//! binder  ::= '$' name | '_'
//! choice  ::= '{' text ':' number (',' text ':' number)* '}'   (anywhere in sql)
//!             -- a free variable over a declared set; written twice (same
//!             -- text) it is one variable; `(a, b)` stands for `a, b`
//! accuracy::= EXACT | ERROR (abs | rel | rank) '<=' number [ DELTA number ]
//! group   ::= GROUP '(' id (',' id)* ')' LATENCY '<=' duration
//! duration::= number ('ms' | 's' | 'm' | 'h')
//! ```
//!
//! Then the checks of [`check_intent`]: one binder per variable, every
//! hole bound, no cycle (the queries are put in round order), each query
//! on one clock, triggers and groups valid. A query with choices is first
//! made one query per combination of alternatives ([`alternatives_of`]).

use std::collections::{BTreeMap, BTreeSet};

use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::workload::{QueryLanguage, SqlDialect};

use crate::lex::{statement_ends, tokens, Token, TokenKind, COMPARISONS};
use crate::{
    ExclusiveChoice, Hole, HolePosition, Intent, IntentGroupLatencyBound, IntentQuery, SilError,
};

/// The built-in evaluation time.
pub(crate) const NOW: &str = "now";

pub(crate) fn parse_program(text: &str) -> Result<Vec<Intent>, SilError> {
    let mut declared = choice_declarations(text)?.into_iter();
    let mut intents: Vec<Intent> = Vec::new();
    let mut start = 0;
    let mut ends = statement_ends(text);
    ends.push(text.len());
    for end in ends {
        let statement = &text[start..end];
        let offset = start;
        start = end + 1;
        if statement.trim().is_empty() {
            continue;
        }
        let toks = tokens(statement);
        let syntax = |at: usize, message: &str| SilError::Syntax {
            offset: offset + at,
            message: message.to_string(),
        };
        // A statement of comments only.
        let Some(first) = toks.first() else {
            continue;
        };
        if first.is_word(statement, "INTENT") {
            let fail = || syntax(0, "expected INTENT name [EVERY duration]");
            let Some(name) = toks.get(1).filter(|t| t.kind == TokenKind::Word) else {
                return Err(fail());
            };
            let round_interval_ms = match &toks[2..] {
                [] => None,
                [every, duration] if every.is_word(statement, "EVERY") => {
                    Some(interval_ms(statement, duration).map_err(|(at, m)| syntax(at, &m))?)
                }
                _ => return Err(fail()),
            };
            intents.push(Intent {
                name: name.text(statement).to_string(),
                round_interval_ms,
                queries: Vec::new(),
                group_latency_bounds: Vec::new(),
                declared_choices: declared.next().unwrap_or_default(),
            });
            continue;
        }
        if is_choice_declaration(statement, &toks) {
            if intents.is_empty() {
                return Err(syntax(0, "a statement before the first INTENT"));
            }
            continue;
        }
        if first.is_word(statement, "PARAM") {
            let variable = toks
                .get(1)
                .filter(|t| t.kind == TokenKind::Variable)
                .map(|t| t.text(statement)[1..].to_string())
                .unwrap_or_default();
            return Err(SilError::ClientParameterNotSupported { variable });
        }
        let Some(intent) = intents.last_mut() else {
            return Err(syntax(0, "a statement before the first INTENT"));
        };
        if first.is_word(statement, "GROUP") {
            intent
                .group_latency_bounds
                .push(parse_group(statement, &toks).map_err(|(at, m)| syntax(at, &m))?);
        } else {
            let queries = parse_query(statement, &toks, &intent.declared_choices).map_err(
                |error| match error {
                    QueryError::Syntax(at, message) => syntax(at, &message),
                    QueryError::Sil(error) => error,
                },
            )?;
            intent.queries.extend(queries);
        }
    }
    // Ids as written: a query with a choice once, whatever its alternatives.
    let mut seen = BTreeSet::new();
    for query in intents.iter().flat_map(|intent| &intent.queries) {
        let written_id = match &query.exclusive_choice {
            Some(choice) if choice.alternative_index > 0 => continue,
            Some(choice) => &choice.choice_query_id,
            None => &query.query_id,
        };
        if !seen.insert(written_id.clone()) {
            return Err(SilError::DuplicateQueryId {
                query_id: written_id.clone(),
            });
        }
    }
    for intent in &mut intents {
        check_intent(intent)?;
    }
    Ok(intents)
}

/// A declared choice: its variable and each alternative's value text and
/// probability (`W`, `[("5m", 0.6), ("1h", 0.4)]`).
type DeclaredChoice = (String, Vec<(String, f64)>);

/// Whether `toks` are a choice declaration, `$W := {…}`.
fn is_choice_declaration(statement: &str, toks: &[Token]) -> bool {
    matches!(toks, [variable, assign, ..]
        if variable.kind == TokenKind::Variable && assign.is(statement, ":="))
}

/// Each intent's choice declarations (`$W := {5m: 0.6, 1h: 0.4};`), in
/// intent order, so a query may read a choice declared after it.
fn choice_declarations(text: &str) -> Result<Vec<Vec<DeclaredChoice>>, SilError> {
    let mut intents: Vec<Vec<DeclaredChoice>> = Vec::new();
    let mut start = 0;
    let mut ends = statement_ends(text);
    ends.push(text.len());
    for end in ends {
        let statement = &text[start..end];
        let offset = start;
        start = end + 1;
        let toks = tokens(statement);
        if toks.first().is_some_and(|t| t.is_word(statement, "INTENT")) {
            intents.push(Vec::new());
        } else if is_choice_declaration(statement, &toks) {
            let Some(declared) = intents.last_mut() else {
                continue;
            };
            let (variable, alternatives) =
                parse_choice_declaration(statement, &toks).map_err(|error| match error {
                    QueryError::Syntax(at, message) => SilError::Syntax {
                        offset: offset + at,
                        message,
                    },
                    QueryError::Sil(error) => error,
                })?;
            if declared.iter().any(|(known, _)| *known == variable) {
                return Err(SilError::InvalidChoiceDeclaration {
                    variable,
                    message: "declared twice".into(),
                });
            }
            declared.push((variable, alternatives));
        }
    }
    Ok(intents)
}

/// `$W := {value: probability, …}`: the values all durations (`5m`) or all
/// numbers (`10`), the probabilities in [0, 1] adding to at most 1, not all
/// 0. Alternatives of probability 0 are dropped.
fn parse_choice_declaration(statement: &str, toks: &[Token]) -> Result<DeclaredChoice, QueryError> {
    let variable = toks[0].text(statement)[1..].to_string();
    if variable.eq_ignore_ascii_case(NOW) {
        return Err(QueryError::Sil(SilError::ReservedVariable {
            query_id: "the declaration".into(),
            variable,
        }));
    }
    let invalid = |message: String| {
        QueryError::Sil(SilError::InvalidChoiceDeclaration {
            variable: variable.clone(),
            message,
        })
    };
    let expected = || {
        QueryError::Syntax(
            toks[0].range.start,
            format!("expected ${variable} := {{value: probability, …}}"),
        )
    };
    let [open, entries @ .., close] = &toks[2..] else {
        return Err(expected());
    };
    if !open.is(statement, "{") || !close.is(statement, "}") || entries.is_empty() {
        return Err(expected());
    }
    let mut alternatives = Vec::new();
    for entry in entries.split(|t| t.is(statement, ",")) {
        let [value, colon, first, ..] = entry else {
            return Err(expected());
        };
        if !colon.is(statement, ":") {
            return Err(expected());
        }
        let value = value.text(statement).to_string();
        let probability_text = &statement[first.range.start..entry[entry.len() - 1].range.end];
        let probability: f64 = probability_text.parse().map_err(|_| {
            invalid(format!(
                "the probability {probability_text} of {value} is not a number"
            ))
        })?;
        if !(0.0..=1.0).contains(&probability) {
            return Err(invalid(format!(
                "the probability {probability_text} of {value} is not in [0, 1]"
            )));
        }
        alternatives.push((value, probability));
    }
    let mut values: Vec<ChoiceValue> = Vec::new();
    for (text, _) in &alternatives {
        let value = choice_value(text).ok_or_else(|| {
            invalid(format!(
                "{text} is not a duration in ms, s, m or h (5m) or a finite number (10)"
            ))
        })?;
        if value == ChoiceValue::Duration(0.0) {
            return Err(invalid(format!("{text} is an empty window")));
        }
        if values.contains(&value) {
            return Err(invalid(format!(
                "{text} is the value of another alternative"
            )));
        }
        values.push(value);
    }
    let is_duration = |value: &ChoiceValue| matches!(value, ChoiceValue::Duration(_));
    if values
        .iter()
        .any(|value| is_duration(value) != is_duration(&values[0]))
    {
        return Err(invalid(
            "its values must be of one kind: all durations (5m) or all numbers (10)".into(),
        ));
    }
    let total: f64 = alternatives.iter().map(|(_, p)| p).sum();
    if total > 1.0 + 1e-9 {
        return Err(invalid(format!(
            "its probabilities add to {total}, more than 1"
        )));
    }
    alternatives.retain(|(_, p)| *p > 0.0);
    if alternatives.is_empty() {
        return Err(invalid("no alternative is ever asked".into()));
    }
    Ok((variable, alternatives))
}

/// A declared choice's value: a duration in ms or a number.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ChoiceValue {
    Duration(f64),
    Number(f64),
}

/// `5m` as a duration of 300 000 ms, `10` or `0.99` as a number; `None`
/// for neither (an unknown unit such as `1d`, `inf`, `NaN`).
fn choice_value(text: &str) -> Option<ChoiceValue> {
    match duration_ms(text) {
        Some(ms) => Some(ChoiceValue::Duration(ms)),
        None => text
            .parse::<f64>()
            .ok()
            .filter(|number| number.is_finite())
            .map(ChoiceValue::Number),
    }
}

/// `value` of a declared choice written in a query of `language`: a
/// duration as an SQL `INTERVAL` of seconds, or as written in PromQL; a
/// number as written.
fn choice_value_text(value: &str, language: &QueryLanguage) -> String {
    match (duration_ms(value), language) {
        (Some(ms), QueryLanguage::SQL(_)) => format!("INTERVAL '{} seconds'", ms / 1000.0),
        _ => value.to_string(),
    }
}

/// A positive duration token in whole ms.
fn interval_ms(statement: &str, duration: &Token) -> Result<u64, Syntax> {
    duration_ms(duration.text(statement))
        .filter(|ms| *ms >= 1.0)
        .map(|ms| ms as u64)
        .ok_or_else(|| {
            (
                duration.range.start,
                "expected a positive duration".to_string(),
            )
        })
}

/// `"10s"` in ms; `None` when not a number with a unit.
fn duration_ms(text: &str) -> Option<f64> {
    let split = text.find(|c: char| c.is_ascii_alphabetic())?;
    let (number, unit) = text.split_at(split);
    let factor = match unit.to_ascii_lowercase().as_str() {
        "ms" => 1.0,
        "s" => 1_000.0,
        "m" => 60_000.0,
        "h" => 3_600_000.0,
        _ => return None,
    };
    let value: f64 = number.parse().ok()?;
    (value.is_finite() && value >= 0.0).then_some(value * factor)
}

type Syntax = (usize, String);

fn parse_group(statement: &str, toks: &[Token]) -> Result<IntentGroupLatencyBound, Syntax> {
    let fail = |at: usize| (at, "expected GROUP (id, …) LATENCY <= duration".to_string());
    let mut i = 1;
    if !toks.get(i).is_some_and(|t| t.is(statement, "(")) {
        return Err(fail(0));
    }
    i += 1;
    // `id (, id)*` up to the `)`.
    let mut query_ids = Vec::new();
    loop {
        let Some(token) = toks.get(i) else {
            return Err(fail(statement.len()));
        };
        if token.is(statement, ")") {
            break;
        }
        let separated = query_ids.is_empty() || toks[i - 1].is(statement, ",");
        if token.kind == TokenKind::Word && separated {
            query_ids.push(token.text(statement).to_string());
        } else if !(token.is(statement, ",") && toks[i - 1].kind == TokenKind::Word) {
            return Err(fail(token.range.start));
        }
        i += 1;
    }
    let rest: Vec<&str> = toks[i + 1..].iter().map(|t| t.text(statement)).collect();
    match rest.as_slice() {
        [latency, "<=", duration] if latency.eq_ignore_ascii_case("LATENCY") => {
            Ok(IntentGroupLatencyBound {
                query_ids,
                max_latency_ms: duration_ms(duration).ok_or_else(|| fail(0))?,
            })
        }
        _ => Err(fail(0)),
    }
}

enum QueryError {
    Syntax(usize, String),
    Sil(SilError),
}

/// The query of one statement, or one per combination of the alternatives
/// of its choices ([`alternatives_of`]).
fn parse_query(
    statement: &str,
    toks: &[Token],
    declared_choices: &[DeclaredChoice],
) -> Result<Vec<IntentQuery>, QueryError> {
    let syntax = |at: usize, message: &str| QueryError::Syntax(at, message.to_string());
    let Some(id) = toks.first().filter(|t| t.kind == TokenKind::Word) else {
        return Err(syntax(0, "expected `id:`"));
    };
    let query_id = id.text(statement).to_string();
    // Its own interval (`q3 EVERY 60s:`); 0 until `check_intent` resolves it.
    let (round_interval_ms, mut i) = match (toks.get(1), toks.get(2)) {
        (Some(every), Some(duration)) if every.is_word(statement, "EVERY") => (
            interval_ms(statement, duration).map_err(|(at, m)| QueryError::Syntax(at, m))?,
            3,
        ),
        _ => (0, 1),
    };
    if !toks.get(i).is_some_and(|t| t.is(statement, ":")) {
        return Err(syntax(
            0,
            "expected a statement: INTENT, GROUP or `id [EVERY d]: … REQUIRE …`",
        ));
    }
    i += 1;
    // Binders.
    let mut output_variables = Vec::new();
    if toks.get(i).is_some_and(|t| t.is(statement, "(")) {
        i += 1;
        loop {
            let token = toks
                .get(i)
                .ok_or_else(|| syntax(statement.len(), "unclosed binders"))?;
            i += 1;
            match token.kind {
                TokenKind::Variable => {
                    let name = token.text(statement)[1..].to_string();
                    if name.eq_ignore_ascii_case(NOW) {
                        return Err(QueryError::Sil(SilError::ReservedVariable {
                            query_id,
                            variable: name,
                        }));
                    }
                    output_variables.push(Some(name));
                }
                TokenKind::Word if token.is(statement, "_") => output_variables.push(None),
                _ if token.is(statement, ",") => {}
                _ if token.is(statement, ")") => break,
                _ => return Err(syntax(token.range.start, "expected $name or _")),
            }
        }
        if !toks.get(i).is_some_and(|t| t.is(statement, ":=")) {
            return Err(syntax(0, "expected := after the binders"));
        }
        i += 1;
    }
    // Trigger and KEYS clauses.
    let mut trigger_rate = None;
    let mut declared_result_rows = None;
    let word_at = |at: usize, word: &str| toks.get(at).is_some_and(|t| t.is_word(statement, word));
    loop {
        if word_at(i, "WHEN") {
            return Err(QueryError::Sil(SilError::InvalidTrigger {
                query_id,
                message: "WHEN is not supported: the upstream query's WHERE, HAVING or LIMIT \
                          decides whether it binds anything, and a query runs only when \
                          its bindings are non-empty"
                    .into(),
            }));
        } else if word_at(i, "WITH") && word_at(i + 1, "RATE") {
            let rate = toks
                .get(i + 2)
                .and_then(|t| t.text(statement).parse::<f64>().ok())
                .ok_or_else(|| syntax(0, "expected WITH RATE number"))?;
            trigger_rate = Some(rate);
            i += 3;
        } else if word_at(i, "KEYS") && toks.get(i + 1).is_some_and(|t| t.is(statement, "~")) {
            declared_result_rows = Some(
                toks.get(i + 2)
                    .and_then(|t| t.text(statement).parse::<u64>().ok())
                    .ok_or_else(|| syntax(0, "expected KEYS ~integer"))?,
            );
            i += 3;
        } else {
            break;
        }
    }
    let rate_given = trigger_rate.is_some();
    let trigger_rate = trigger_rate.unwrap_or(1.0);
    if !(trigger_rate > 0.0 && trigger_rate <= 1.0) {
        return Err(QueryError::Sil(SilError::InvalidTrigger {
            query_id,
            message: format!("rate {trigger_rate} is not in (0, 1]"),
        }));
    }
    // `PROMQL` before a PromQL query's text; SQL otherwise.
    let language = if word_at(i, "PROMQL") {
        i += 1;
        QueryLanguage::PromQL
    } else {
        QueryLanguage::SQL(SqlDialect::DataFusionSQL)
    };
    // The query up to the last REQUIRE.
    let require = (i..toks.len())
        .rev()
        .find(|&j| word_at(j, "REQUIRE"))
        .ok_or_else(|| syntax(statement.len(), "expected REQUIRE"))?;
    if require == i {
        return Err(syntax(0, "expected a query before REQUIRE"));
    }
    let sql_start = toks[i].range.start;
    let text_template = &statement[sql_start..toks[require - 1].range.end];
    let (accuracy, max_latency_ms) = parse_require(statement, &toks[require + 1..])
        .map_err(|m| syntax(toks[require].range.start, &m))?;
    let in_place =
        alternatives_of(&query_id, text_template, &language).map_err(|error| match error {
            QueryError::Syntax(at, message) => QueryError::Syntax(sql_start + at, message),
            error => error,
        })?;
    let invalid_choice = |message: &str| {
        QueryError::Sil(SilError::InvalidChoice {
            query_id: query_id.clone(),
            message: message.into(),
        })
    };
    // A named choice read: one alternative per declared value, each with
    // `$W` written as its value.
    let (alternatives, choice_variable) =
        match named_choices_read(text_template, declared_choices).as_slice() {
            [] => (in_place, None),
            [(variable, values)] => {
                if in_place[0].1.is_some() {
                    return Err(invalid_choice(
                        "a query reads one choice: a named choice and one written in place \
                         are not supported together",
                    ));
                }
                if let Some(message) = choice_in_a_row_position(text_template, variable) {
                    return Err(invalid_choice(&message));
                }
                let alternatives = values
                    .iter()
                    .map(|(value, probability)| {
                        let text = with_variable_as(
                            text_template,
                            variable,
                            &choice_value_text(value, &language),
                        );
                        (text, Some(*probability))
                    })
                    .collect();
                (alternatives, Some(variable.clone()))
            }
            _ => {
                return Err(invalid_choice(
                    "a query reads one choice: two named choices are not supported together",
                ))
            }
        };
    if alternatives[0].1.is_some() && choice_variable.is_none() && !output_variables.is_empty() {
        return Err(QueryError::Sil(SilError::InvalidChoice {
            query_id,
            message: "a query with a choice binds no variable: its readers would not \
                      know which alternative's result they read"
                .into(),
        }));
    }
    let mut queries = Vec::with_capacity(alternatives.len());
    // The variables the first alternative reads: every alternative of a
    // choice reads the same, so all run on one clock at one trigger rate.
    let mut variables_read: Option<BTreeSet<String>> = None;
    for (index, (text_template, probability)) in alternatives.into_iter().enumerate() {
        let holes = holes_of(&query_id, &text_template, &language).map_err(QueryError::Sil)?;
        let variables: BTreeSet<String> = holes.iter().map(|h| h.variable.clone()).collect();
        if variables_read.get_or_insert_with(|| variables.clone()) != &variables {
            return Err(QueryError::Sil(SilError::InvalidChoice {
                query_id,
                message: "the alternatives of a choice read different variables; \
                          they must run on one clock at one trigger rate"
                    .into(),
            }));
        }
        if rate_given && holes.is_empty() {
            return Err(QueryError::Sil(SilError::InvalidTrigger {
                query_id,
                message: "WITH RATE is the chance a dependent query is triggered; \
                          a query reading no variable runs every round of its interval"
                    .into(),
            }));
        }
        let exclusive_choice = probability.map(|probability| ExclusiveChoice {
            choice_query_id: query_id.clone(),
            choice_variable: choice_variable.clone(),
            alternative_index: index,
            probability,
        });
        queries.push(IntentQuery {
            query_id: match &exclusive_choice {
                Some(_) => format!("{query_id}#{index}"),
                None => query_id.clone(),
            },
            round_interval_ms,
            output_variables: output_variables.clone(),
            language: language.clone(),
            text_template,
            holes,
            accuracy: accuracy.clone(),
            max_latency_ms,
            trigger_rate,
            declared_result_rows,
            exclusive_choice,
        });
    }
    Ok(queries)
}

/// The declared choices `text` reads (`$W`), each once, in text order.
fn named_choices_read<'d>(text: &str, declared: &'d [DeclaredChoice]) -> Vec<&'d DeclaredChoice> {
    let mut read: Vec<&DeclaredChoice> = Vec::new();
    for token in tokens(text) {
        if token.kind != TokenKind::Variable {
            continue;
        }
        let name = &token.text(text)[1..];
        if let Some(choice) = declared.iter().find(|(variable, _)| variable == name) {
            if !read.iter().any(|known| known.0 == choice.0) {
                read.push(choice);
            }
        }
    }
    read
}

/// Why `$variable`, a choice, stands where a row hole would: as an IN-list
/// item (`host IN $W`, `x IN ($W, 3)`) or as a whole comparison operand
/// (`bytes > $W`); `None` when it does not. Inside an arithmetic operand of
/// a comparison it is a value (`$now - $W < ts`).
fn choice_in_a_row_position(text: &str, variable: &str) -> Option<String> {
    let toks = tokens(text);
    let comparison = |t: Option<&Token>| {
        t.is_some_and(|t| t.kind == TokenKind::Operator && COMPARISONS.contains(&t.text(text)))
    };
    let arithmetic = |t: Option<&Token>| {
        t.is_some_and(|t| t.kind == TokenKind::Operator && !COMPARISONS.contains(&t.text(text)))
    };
    // The token before the parenthesis enclosing `index`, if any.
    let before_enclosing = |index: usize| {
        let mut depth = 0i32;
        for j in (0..index).rev() {
            if toks[j].is(text, ")") {
                depth += 1;
            } else if toks[j].is(text, "(") {
                if depth == 0 {
                    return j.checked_sub(1).map(|p| &toks[p]);
                }
                depth -= 1;
            }
        }
        None
    };
    toks.iter().enumerate().find_map(|(index, token)| {
        if token.kind != TokenKind::Variable || token.text(text)[1..] != *variable {
            return None;
        }
        let previous = index.checked_sub(1).map(|p| &toks[p]);
        let next = toks.get(index + 1);
        let in_list = previous.is_some_and(|t| t.is_word(text, "IN"))
            || before_enclosing(index).is_some_and(|t| t.is_word(text, "IN"));
        let operand = (comparison(previous) || comparison(next))
            && !arithmetic(previous)
            && !arithmetic(next);
        (in_list || operand).then(|| {
            format!("${variable} is a choice, one value per round, not a row hole to compare with")
        })
    })
}

/// `text` with each `$variable` token written as `value`.
fn with_variable_as(text: &str, variable: &str, value: &str) -> String {
    let mut out = String::new();
    let mut at = 0;
    for token in tokens(text) {
        if token.kind == TokenKind::Variable && token.text(text)[1..] == *variable {
            out.push_str(&text[at..token.range.start]);
            out.push_str(value);
            at = token.range.end;
        }
    }
    out.push_str(&text[at..]);
    out
}

/// One weighted choice of a query's text: its byte range (`{` to `}`) and
/// each alternative asked with a positive probability, its text and
/// probability.
type Choice = (std::ops::Range<usize>, Vec<(String, f64)>);

/// The most alternatives the choices of one query make, combined.
const MAX_ALTERNATIVES_PER_QUERY: usize = 1_000;

/// `sql` with each combination of its choices' alternatives asked with a
/// positive probability (`{count: 0.4, approx_distinct: 0.6}(dst)`, the
/// first choice varying slowest), each choice replaced by the
/// alternative's text, with the combination's probability (the product);
/// `sql` itself with `None` when it has no choice. An alternative is the
/// text before an entry's last top-level `:`, its probability the number
/// after it; entries are split at top-level commas, so an alternative may
/// hold `f(a, b)`, and one in parentheses is substituted without them
/// (`(region, service)`). Equal choices are one free variable, taking one
/// alternative everywhere they are written (a free GROUP BY in the select
/// list and in GROUP BY). Refused: an unclosed, nested or empty choice, a
/// probability that is not a number in [0, 1], a choice whose
/// probabilities add to more than 1, or no alternative asked.
///
/// In PromQL, `{` starts a choice only right after `[` or `offset` (a
/// duration); any other `{…}` is a label matcher, left as it is.
fn alternatives_of(
    query_id: &str,
    sql: &str,
    language: &QueryLanguage,
) -> Result<Vec<(String, Option<f64>)>, QueryError> {
    let toks = tokens(sql);
    let syntax = |at: usize| {
        QueryError::Syntax(
            at,
            "expected a choice {alternative: probability, …}".to_string(),
        )
    };
    let invalid = |message: String| {
        QueryError::Sil(SilError::InvalidChoice {
            query_id: query_id.to_string(),
            message,
        })
    };
    // Each choice's byte range and alternatives.
    let mut choices: Vec<Choice> = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if toks[i].is(sql, "}") {
            return Err(syntax(toks[i].range.start));
        }
        if !toks[i].is(sql, "{") {
            i += 1;
            continue;
        }
        let at_duration = i
            .checked_sub(1)
            .is_some_and(|p| toks[p].is(sql, "[") || toks[p].is_word(sql, "offset"));
        if *language == QueryLanguage::PromQL && !at_duration {
            // A label matcher: skip to its `}`.
            i = (i + 1..toks.len())
                .find(|&j| toks[j].is(sql, "}"))
                .ok_or_else(|| syntax(toks[i].range.start))?
                + 1;
            continue;
        }
        let open = i;
        let close = (open + 1..toks.len())
            .find(|&j| toks[j].is(sql, "}") || toks[j].is(sql, "{"))
            .filter(|&j| toks[j].is(sql, "}"))
            .ok_or_else(|| syntax(toks[open].range.start))?;
        // Entries split at commas outside parentheses and brackets.
        let mut entries: Vec<&[Token]> = Vec::new();
        let (mut depth, mut start) = (0i32, open + 1);
        for j in open + 1..=close {
            let token = &toks[j];
            if token.is(sql, "(") || token.is(sql, "[") {
                depth += 1;
            } else if token.is(sql, ")") || token.is(sql, "]") {
                depth -= 1;
            } else if j == close || (depth == 0 && token.is(sql, ",")) {
                entries.push(&toks[start..j]);
                start = j + 1;
            }
        }
        let mut alternatives = Vec::with_capacity(entries.len());
        for entry in entries {
            let mut depth = 0i32;
            let mut colon = None;
            for (j, token) in entry.iter().enumerate() {
                if token.is(sql, "(") || token.is(sql, "[") {
                    depth += 1;
                } else if token.is(sql, ")") || token.is(sql, "]") {
                    depth -= 1;
                } else if depth == 0 && token.kind == TokenKind::Punctuation && token.is(sql, ":") {
                    colon = Some(j);
                }
            }
            let at = entry
                .first()
                .map_or(toks[open].range.start, |t| t.range.start);
            let colon = colon
                .filter(|&j| j > 0 && j + 1 < entry.len())
                .ok_or_else(|| syntax(at))?;
            let text = &sql[entry[0].range.start..entry[colon - 1].range.end];
            let probability_text =
                sql[entry[colon].range.end..entry[entry.len() - 1].range.end].trim();
            let probability: f64 = probability_text.parse().map_err(|_| syntax(at))?;
            if !(0.0..=1.0).contains(&probability) {
                return Err(invalid(format!(
                    "the probability {probability_text} of `{text}` is not in [0, 1]"
                )));
            }
            alternatives.push((without_enclosing_parentheses(text).to_string(), probability));
        }
        let total: f64 = alternatives.iter().map(|(_, p)| p).sum();
        if total > 1.0 + 1e-9 {
            return Err(invalid(format!(
                "the probabilities of a choice add to {total}, more than 1"
            )));
        }
        alternatives.retain(|(_, p)| *p > 0.0);
        if alternatives.is_empty() {
            return Err(invalid("no alternative of a choice is ever asked".into()));
        }
        choices.push((toks[open].range.start..toks[close].range.end, alternatives));
        i = close + 1;
    }
    if choices.is_empty() {
        return Ok(vec![(sql.to_string(), None)]);
    }
    // One free variable may be written several times (a free GROUP BY in
    // the select list and in GROUP BY): equal choices are one, taking one
    // alternative everywhere. The same alternatives with other
    // probabilities are refused.
    let mut distinct: Vec<&Vec<(String, f64)>> = Vec::new();
    let mut choice_of_occurrence = Vec::with_capacity(choices.len());
    for (_, alternatives) in &choices {
        let texts = |a: &Vec<(String, f64)>| a.iter().map(|(t, _)| t.clone()).collect::<Vec<_>>();
        let index = match distinct
            .iter()
            .position(|known| texts(known) == texts(alternatives))
        {
            Some(index) if distinct[index] == alternatives => index,
            Some(_) => {
                return Err(invalid(
                    "one choice is written twice with different probabilities".into(),
                ))
            }
            None => {
                distinct.push(alternatives);
                distinct.len() - 1
            }
        };
        choice_of_occurrence.push(index);
    }
    let combinations: usize = distinct.iter().map(|a| a.len()).product();
    if combinations > MAX_ALTERNATIVES_PER_QUERY {
        return Err(invalid(format!(
            "its choices make {combinations} alternatives, more than {MAX_ALTERNATIVES_PER_QUERY}"
        )));
    }
    // Every combination (an alternative per distinct choice), the first
    // choice varying slowest.
    let mut picks: Vec<(Vec<usize>, f64)> = vec![(Vec::new(), 1.0)];
    for alternatives in &distinct {
        picks = picks
            .into_iter()
            .flat_map(|(pick, probability)| {
                alternatives.iter().enumerate().map(move |(index, (_, p))| {
                    let mut pick = pick.clone();
                    pick.push(index);
                    (pick, probability * p)
                })
            })
            .collect();
    }
    Ok(picks
        .into_iter()
        .map(|(pick, probability)| {
            let mut text = String::new();
            let mut at = 0;
            for ((range, _), &choice) in choices.iter().zip(&choice_of_occurrence) {
                text.push_str(&sql[at..range.start]);
                text.push_str(&distinct[choice][pick[choice]].0);
                at = range.end;
            }
            text.push_str(&sql[at..]);
            (text, Some(probability))
        })
        .collect())
}

/// `text` without one pair of parentheses enclosing all of it
/// (`(region, service)` is `region, service`), so an alternative may hold
/// a list; any other text unchanged.
fn without_enclosing_parentheses(text: &str) -> &str {
    let Some(inner) = text.strip_prefix('(').and_then(|t| t.strip_suffix(')')) else {
        return text;
    };
    // The first `(` must close at the end, not earlier (`(a) + (b)`).
    let mut depth = 0i32;
    for c in inner.chars() {
        match c {
            '(' => depth += 1,
            ')' if depth == 0 => return text,
            ')' => depth -= 1,
            _ => {}
        }
    }
    inner.trim()
}

fn parse_require(statement: &str, toks: &[Token]) -> Result<(AccuracyTarget, Option<f64>), String> {
    let texts: Vec<&str> = toks.iter().map(|t| t.text(statement)).collect();
    let number = |text: &str| {
        text.parse::<f64>()
            .map_err(|_| format!("{text} is not a number"))
    };
    let (accuracy, rest) = match texts.as_slice() {
        [exact, rest @ ..] if exact.eq_ignore_ascii_case("EXACT") => {
            (AccuracyTarget::exact(), rest)
        }
        [error, metric, "<=", epsilon, rest @ ..] if error.eq_ignore_ascii_case("ERROR") => {
            let metric = match metric.to_ascii_lowercase().as_str() {
                "abs" => AccuracyMetric::ABSOLUTE,
                "rel" => AccuracyMetric::Relative,
                "rank" => AccuracyMetric::Rank,
                other => return Err(format!("unknown error metric {other} (abs, rel, rank)")),
            };
            let target = AccuracyTarget::max_error(number(epsilon)?).accuracy_metric(metric);
            match rest {
                [delta, value, rest @ ..] if delta.eq_ignore_ascii_case("DELTA") => {
                    (target.failure_probability(number(value)?), rest)
                }
                rest => (target, rest),
            }
        }
        _ => return Err("expected EXACT or ERROR metric <= ε [DELTA δ]".into()),
    };
    let latency = match rest {
        [] => None,
        [",", latency, "<=", duration] if latency.eq_ignore_ascii_case("LATENCY") => {
            Some(duration_ms(duration).ok_or_else(|| format!("{duration} is not a duration"))?)
        }
        _ => return Err("expected `, LATENCY <= duration`".into()),
    };
    Ok((accuracy, latency))
}

/// The variable holes of `sql`, each in a constant position.
fn holes_of(query_id: &str, sql: &str, language: &QueryLanguage) -> Result<Vec<Hole>, SilError> {
    if *language == QueryLanguage::PromQL {
        return promql_holes_of(query_id, sql);
    }
    let toks = tokens(sql);
    let mut holes = Vec::new();
    for (index, token) in toks.iter().enumerate() {
        if token.kind != TokenKind::Variable {
            continue;
        }
        let variable = token.text(sql)[1..].to_string();
        if variable.eq_ignore_ascii_case(NOW) {
            continue;
        }
        let previous = index.checked_sub(1).map(|p| &toks[p]);
        let next = toks.get(index + 1);
        let is_comparison = |t: Option<&Token>| {
            t.is_some_and(|t| t.kind == TokenKind::Operator && COMPARISONS.contains(&t.text(sql)))
        };
        // An operand beside arithmetic or a call is computation.
        let computes = |t: Option<&Token>| {
            t.is_some_and(|t| {
                (t.kind == TokenKind::Operator && !COMPARISONS.contains(&t.text(sql)))
                    || t.is(sql, "(")
                    || t.is(sql, ".")
            })
        };
        let position = if previous.is_some_and(|t| t.is_word(sql, "IN")) && !computes(next) {
            HolePosition::InList
        } else if (is_comparison(previous) && !computes(next))
            || (is_comparison(next) && !computes(previous))
        {
            HolePosition::Comparison
        } else {
            return Err(SilError::HoleInNonConstantPosition {
                query_id: query_id.to_string(),
                variable,
            });
        };
        holes.push(Hole {
            variable,
            position,
            byte_range: token.range.clone(),
        });
    }
    Ok(holes)
}

/// The holes of a PromQL query: each label value set `=~"$x"`, the quoted
/// value naming the variable, the hole's range the quoted text. It reads
/// exact membership of the label's value in `$x`'s rows, not a regex. Only
/// a quoted string right after a matcher operator is read: one elsewhere
/// (`label_replace(v, "dst", "$1", "host", "(.*)")`) or a regex that is no
/// variable name (`=~"$^"`) is left as written. Refused: a variable outside
/// quotes (a metric name, a label, a function, a duration, `$now`), a
/// variable after another matcher (`="$H"`, `!~"$H"`), and `=~"$1"`, which
/// would read as the query parameter the lowering writes.
fn promql_holes_of(query_id: &str, text: &str) -> Result<Vec<Hole>, SilError> {
    let toks = tokens(text);
    let mut holes = Vec::new();
    let refused = |variable: &str| SilError::HoleInNonConstantPosition {
        query_id: query_id.to_string(),
        variable: variable.to_string(),
    };
    for (index, token) in toks.iter().enumerate() {
        if token.kind == TokenKind::Variable {
            return Err(refused(&token.text(text)[1..]));
        }
        let Some(variable) = (token.kind == TokenKind::Quoted)
            .then(|| token.text(text).get(1..token.range.len() - 1))
            .flatten()
            .and_then(|inner| inner.strip_prefix('$'))
        else {
            continue;
        };
        let before = |offset: usize| index.checked_sub(offset).map(|p| toks[p].text(text));
        // The matcher operator the quoted value follows, if any.
        let matcher = match (before(2), before(1)) {
            (Some("="), Some("~")) => "=~",
            (Some("!"), Some("~")) => "!~",
            (_, Some(op @ ("=" | "!="))) => op,
            _ => continue,
        };
        let names_a_variable = variable.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && variable
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_');
        let a_parameter = !variable.is_empty() && variable.bytes().all(|b| b.is_ascii_digit());
        match (matcher, names_a_variable) {
            ("=~", true) if !variable.eq_ignore_ascii_case(NOW) => holes.push(Hole {
                variable: variable.to_string(),
                position: HolePosition::InList,
                byte_range: token.range.clone(),
            }),
            (_, true) => return Err(refused(variable)),
            ("=~", false) if a_parameter => return Err(refused(variable)),
            _ => {}
        }
    }
    Ok(holes)
}

/// Checks one intent and puts its queries in round order.
fn check_intent(intent: &mut Intent) -> Result<(), SilError> {
    // Each variable's binders: one query, or one alternative per index of
    // the named choice it binds under (`q1#0`, `q1#1` binding `$U` under
    // `$W`), with that choice.
    let mut binder: BTreeMap<String, (Option<String>, BTreeMap<usize, String>)> = BTreeMap::new();
    for query in &intent.queries {
        let named = query
            .exclusive_choice
            .as_ref()
            .and_then(|choice| Some((choice.choice_variable.clone()?, choice.alternative_index)));
        for variable in query.output_variables.iter().flatten() {
            if intent
                .declared_choices
                .iter()
                .any(|(declared, _)| declared == variable)
            {
                return Err(SilError::VariableBoundTwice {
                    variable: variable.clone(),
                    first: "the declaration".into(),
                    second: query.query_id.clone(),
                });
            }
            let named_variable = named.as_ref().map(|(choice, _)| choice.clone());
            let index = named.as_ref().map_or(0, |(_, index)| *index);
            let (choice, alternatives) = binder
                .entry(variable.clone())
                .or_insert_with(|| (named_variable.clone(), BTreeMap::new()));
            // A second binder: another query, or one of another choice.
            let first = match *choice == named_variable {
                true => alternatives.get(&index),
                false => alternatives.values().next(),
            };
            if let Some(first) = first.cloned() {
                return Err(SilError::VariableBoundTwice {
                    variable: variable.clone(),
                    first,
                    second: query.query_id.clone(),
                });
            }
            alternatives.insert(index, query.query_id.clone());
        }
    }
    // The query binding `variable` for `query`: under a named choice, the
    // binder's alternative of the same index, which `query` must read too.
    let bound_by = |variable: &str, query: &IntentQuery| -> Result<Option<String>, SilError> {
        let Some((choice, alternatives)) = binder.get(variable) else {
            return Ok(None);
        };
        let index = match choice {
            None => 0,
            Some(choice) => match &query.exclusive_choice {
                Some(own) if own.choice_variable.as_ref() == Some(choice) => own.alternative_index,
                _ => {
                    return Err(SilError::InvalidChoice {
                        query_id: query.query_id.clone(),
                        message: format!(
                            "it reads ${variable}, bound under the choice ${choice}, so it must \
                             read ${choice} too and take the same alternative"
                        ),
                    })
                }
            },
        };
        Ok(alternatives.get(&index).cloned())
    };
    // Each query's upstream queries, by position and by id.
    let position: BTreeMap<String, usize> = intent
        .queries
        .iter()
        .enumerate()
        .map(|(i, q)| (q.query_id.clone(), i))
        .collect();
    let mut upstream: Vec<BTreeSet<usize>> = Vec::new();
    let mut upstream_ids: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for query in &intent.queries {
        let mut set = BTreeSet::new();
        for variable in query.input_variables() {
            match bound_by(variable, query)? {
                Some(bound_by) => {
                    set.insert(position[bound_by.as_str()]);
                    upstream_ids
                        .entry(query.query_id.clone())
                        .or_default()
                        .insert(bound_by);
                }
                // No query binds it: the asker gives one value at each ask,
                // so it may stand only where one value does.
                None if query
                    .holes
                    .iter()
                    .filter(|hole| hole.variable == variable)
                    .all(|hole| hole.position == HolePosition::Comparison) => {}
                None => {
                    return Err(SilError::UnboundVariable {
                        query_id: query.query_id.clone(),
                        variable: variable.to_string(),
                    })
                }
            }
        }
        upstream.push(set);
    }
    // Round order: repeatedly the first query in source order whose
    // upstream queries are placed.
    let mut placed = vec![false; intent.queries.len()];
    let mut order = Vec::new();
    while order.len() < intent.queries.len() {
        let next = (0..intent.queries.len())
            .find(|&q| !placed[q] && upstream[q].iter().all(|&u| placed[u]));
        let Some(next) = next else {
            return Err(SilError::Cycle {
                intent: intent.name.clone(),
                queries: (0..intent.queries.len())
                    .filter(|&q| !placed[q])
                    .map(|q| intent.queries[q].query_id.clone())
                    .collect(),
            });
        };
        placed[next] = true;
        order.push(next);
    }
    let mut queries: Vec<Option<IntentQuery>> = intent.queries.drain(..).map(Some).collect();
    intent.queries = order
        .into_iter()
        .map(|q| queries[q].take().unwrap())
        .collect();
    resolve_intervals(intent, &upstream_ids)?;
    // The readers of one named choice take one alternative a round, so
    // they run on one clock.
    let mut clock_of_choice: BTreeMap<&str, u64> = BTreeMap::new();
    for query in &intent.queries {
        let Some(choice) = &query.exclusive_choice else {
            continue;
        };
        let Some(variable) = &choice.choice_variable else {
            continue;
        };
        let clock = *clock_of_choice
            .entry(variable.as_str())
            .or_insert(query.round_interval_ms);
        if clock != query.round_interval_ms {
            return Err(SilError::InvalidChoice {
                query_id: choice.choice_query_id.clone(),
                message: format!(
                    "it reads ${variable} every {} ms, another reader every {clock} ms; the \
                     readers of one choice take one alternative a round, so they run on one clock",
                    query.round_interval_ms
                ),
            });
        }
    }
    let interval_of: BTreeMap<&str, u64> = intent
        .queries
        .iter()
        .map(|q| (q.query_id.as_str(), q.round_interval_ms))
        .collect();
    for group in &intent.group_latency_bounds {
        if group.query_ids.is_empty() {
            return Err(SilError::InvalidGroup {
                message: "a group names no query".into(),
            });
        }
        let mut named = BTreeSet::new();
        if let Some(twice) = group.query_ids.iter().find(|id| !named.insert(id.as_str())) {
            return Err(SilError::InvalidGroup {
                message: format!("a group names {twice} twice"),
            });
        }
        if let Some(unknown) = group
            .query_ids
            .iter()
            .find(|id| !position.contains_key(id.as_str()))
        {
            let has_a_choice = intent.queries.iter().any(|q| {
                q.exclusive_choice
                    .as_ref()
                    .is_some_and(|choice| &choice.choice_query_id == unknown)
            });
            return Err(SilError::InvalidGroup {
                message: match has_a_choice {
                    true => format!(
                        "{unknown} has a choice, of which one alternative runs a round; \
                         a group over it is not supported"
                    ),
                    false => format!("{unknown} is no query of intent {}", intent.name),
                },
            });
        }
        let intervals: BTreeSet<u64> = group
            .query_ids
            .iter()
            .map(|id| interval_of[id.as_str()])
            .collect();
        if intervals.len() > 1 {
            return Err(SilError::InvalidGroup {
                message: format!(
                    "{:?} run on different intervals ({intervals:?} ms); a group's queries \
                     must run in one round",
                    group.query_ids
                ),
            });
        }
    }
    Ok(())
}

/// Each query's clock, in round order: an independent query's own `EVERY`
/// (written into `round_interval_ms`, 0 when none) or else the intent's; a
/// dependent query's upstreams' common interval.
fn resolve_intervals(
    intent: &mut Intent,
    upstream_ids: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(), SilError> {
    let invalid = |query_id: &str, message: String| SilError::InvalidInterval {
        query_id: query_id.to_string(),
        message,
    };
    let mut resolved: BTreeMap<String, u64> = BTreeMap::new();
    for query in &mut intent.queries {
        let upstreams: BTreeSet<&str> = upstream_ids
            .get(&query.query_id)
            .map(|ids| ids.iter().map(String::as_str).collect())
            .unwrap_or_default();
        let interval = if upstreams.is_empty() {
            match (query.round_interval_ms, intent.round_interval_ms) {
                (0, Some(default)) => default,
                (0, None) => {
                    return Err(invalid(
                        &query.query_id,
                        "a query reading no variable needs `EVERY d` (or the intent's)".into(),
                    ))
                }
                (own, _) => own,
            }
        } else {
            if query.round_interval_ms != 0 {
                return Err(invalid(
                    &query.query_id,
                    "a query reading a variable runs on its upstream's clock and takes no EVERY"
                        .into(),
                ));
            }
            let intervals: BTreeSet<u64> = upstreams.iter().map(|u| resolved[*u]).collect();
            if intervals.len() > 1 {
                return Err(invalid(
                    &query.query_id,
                    format!(
                        "it reads variables of {upstreams:?}, which run on different \
                         intervals ({intervals:?} ms)"
                    ),
                ));
            }
            *intervals.first().expect("an upstream")
        };
        query.round_interval_ms = interval;
        resolved.insert(query.query_id.clone(), interval);
    }
    Ok(())
}

/// `text` with `$now` as `now()` and each hole (a `$x` token, or a
/// PromQL quoted `"$x"`) as `replacement(hole)`.
pub(crate) fn substitute(
    text: &str,
    holes: &[Hole],
    mut replacement: impl FnMut(&Hole) -> String,
) -> String {
    let mut out = String::new();
    let mut at = 0;
    for token in tokens(text) {
        let replaced = match holes.iter().find(|hole| hole.byte_range == token.range) {
            Some(hole) => replacement(hole),
            None if token.kind == TokenKind::Variable => {
                // Every other `$x` is a hole, checked by `holes_of`.
                debug_assert!(
                    token.text(text)[1..].eq_ignore_ascii_case(NOW),
                    "{} is neither a hole nor $now",
                    token.text(text)
                );
                "now()".to_string()
            }
            None => continue,
        };
        out.push_str(&text[at..token.range.start]);
        out.push_str(&replaced);
        at = token.range.end;
    }
    out.push_str(&text[at..]);
    out
}

/// The lightcone of a query with one `col IN $x` hole: the same query
/// without the hole's conjunct, `col` added to its select
/// list and GROUP BY (when not already a key), its HAVING, ORDER BY and
/// LIMIT dropped, and `$now` as `now()`. Its states, kept per `col`, answer
/// the query for every binding of `$x`. `None` for any other shape:
/// several holes, a comparison hole, `NOT IN`, `SELECT DISTINCT`, a
/// column that is not a plain (optionally qualified) name, or a hole not
/// joined to the rest of WHERE by AND.
pub(crate) fn lightcone(sql: &str, holes: &[Hole]) -> Option<String> {
    let [hole] = holes else { return None };
    if hole.position != HolePosition::InList {
        return None;
    }
    let toks = tokens(sql);
    let at = toks.iter().position(|t| t.range == hole.byte_range)?;
    // `col IN $x` or `t.col IN $x`.
    let column = toks.get(at.checked_sub(2)?)?;
    if !matches!(column.kind, TokenKind::Word | TokenKind::Quoted) || column.is_word(sql, "NOT") {
        return None;
    }
    let column_index = match at.checked_sub(3).map(|i| &toks[i]) {
        Some(dot) if dot.is(sql, ".") => at.checked_sub(4)?,
        _ => at - 2,
    };
    let column_start = toks[column_index].range.start;
    let column_text = &sql[column_start..column.range.end];
    // The text the hole's conjunct spans, with the AND (or WHERE) that
    // joins it: `host IN $Y AND`, `AND host IN $Y` or `WHERE host IN $Y`.
    let before = column_index.checked_sub(1).map(|i| &toks[i]);
    let after = toks.get(at + 1);
    let (cut_start, cut_end) = if after.is_some_and(|t| t.is_word(sql, "AND")) {
        (column_start, after?.range.end)
    } else if before.is_some_and(|t| t.is_word(sql, "AND") || t.is_word(sql, "WHERE")) {
        (before?.range.start, hole.byte_range.end)
    } else {
        return None;
    };
    // Top-level clause keywords.
    let mut depth = 0i32;
    let (mut select, mut group_by, mut tail) = (None, None, None);
    for (i, token) in toks.iter().enumerate() {
        if token.is(sql, "(") {
            depth += 1;
        } else if token.is(sql, ")") {
            depth -= 1;
        } else if depth == 0 {
            let next_is_by = toks.get(i + 1).is_some_and(|t| t.is_word(sql, "BY"));
            if token.is_word(sql, "SELECT") && select.is_none() {
                if toks.get(i + 1).is_some_and(|t| t.is_word(sql, "DISTINCT")) {
                    return None;
                }
                select = Some(token.range.end);
            } else if token.is_word(sql, "GROUP") && next_is_by {
                group_by = Some((i + 1, toks[i + 1].range.end));
            } else if tail.is_none()
                && (token.is_word(sql, "HAVING")
                    || token.is_word(sql, "LIMIT")
                    || (token.is_word(sql, "ORDER") && next_is_by))
            {
                tail = Some(token.range.start);
            }
        }
    }
    let select = select?;
    let tail = tail.unwrap_or(sql.len());
    // Only a hole of the top-level WHERE has a lightcone (one in HAVING or
    // past it filters groups, not rows).
    let where_end = group_by.map_or(tail, |(by, _)| toks[by - 1].range.start);
    if cut_end > where_end {
        return None;
    }
    // Whether `col` is already a group key (a word of the GROUP BY list).
    let already_key = group_by.is_some_and(|(by, _)| {
        toks[by + 1..]
            .iter()
            .take_while(|t| t.range.start < tail)
            .any(|t| t.text(sql) == column.text(sql))
    });
    let mut out = String::new();
    out.push_str(&sql[..select]);
    if !already_key {
        out.push(' ');
        out.push_str(column_text);
        out.push(',');
    }
    out.push_str(sql[select..cut_start].trim_end());
    out.push(' ');
    let rest_start = cut_end;
    match group_by {
        Some((_, by_end)) => {
            out.push_str(sql[rest_start..by_end].trim_start());
            if !already_key {
                out.push(' ');
                out.push_str(column_text);
                out.push(',');
            }
            out.push_str(sql[by_end..tail].trim_end());
        }
        None => {
            let rest = sql[rest_start..tail].trim();
            if !rest.is_empty() {
                out.push_str(rest);
                out.push(' ');
            }
            out.push_str("GROUP BY ");
            out.push_str(column_text);
        }
    }
    Some(substitute(&out, &[], |_| unreachable!("no hole")))
}

/// The output name of each top-level select-list item of `sql`: its alias
/// (`… AS c`), or its column (`host`, `f.host`); `None` for an unnamed
/// expression.
pub(crate) fn result_column_names(sql: &str) -> Vec<Option<String>> {
    let toks = tokens(sql);
    let Some(select) = toks.iter().position(|t| t.is_word(sql, "SELECT")) else {
        return Vec::new();
    };
    let mut items: Vec<Vec<&Token>> = vec![Vec::new()];
    let mut depth = 0i32;
    for token in &toks[select + 1..] {
        if token.is(sql, "(") {
            depth += 1;
        } else if token.is(sql, ")") {
            depth -= 1;
        } else if depth == 0 && token.is_word(sql, "FROM") {
            break;
        } else if depth == 0 && token.is(sql, ",") {
            items.push(Vec::new());
            continue;
        }
        items.last_mut().expect("one item at least").push(token);
    }
    items
        .into_iter()
        .map(|item| {
            let name = |token: &Token| {
                let text = token.text(sql);
                match token.kind {
                    TokenKind::Quoted if text.starts_with('"') => {
                        Some(text.trim_matches('"').to_string())
                    }
                    TokenKind::Word => Some(text.to_string()),
                    _ => None,
                }
            };
            match item.as_slice() {
                [.., as_, alias] if as_.is_word(sql, "AS") => name(alias),
                [column] => name(column),
                [_, dot, column] if dot.is(sql, ".") => name(column),
                _ => None,
            }
        })
        .collect()
}

/// `sql` cut at its first top-level `ORDER BY` or `LIMIT`.
pub(crate) fn without_order_by_and_limit(sql: &str) -> String {
    let toks = tokens(sql);
    let mut depth = 0i32;
    for (i, token) in toks.iter().enumerate() {
        if token.is(sql, "(") {
            depth += 1;
        } else if token.is(sql, ")") {
            depth -= 1;
        } else if depth == 0
            && (token.is_word(sql, "LIMIT")
                || (token.is_word(sql, "ORDER")
                    && toks.get(i + 1).is_some_and(|t| t.is_word(sql, "BY"))))
        {
            return sql[..token.range.start].trim_end().to_string();
        }
    }
    sql.to_string()
}
