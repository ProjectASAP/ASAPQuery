//! Intent-level named choice variables (`$W := {5m: 0.6, 1h: 0.4};`). One
//! declaration is one choice the asker makes once per round; every query
//! reading it takes the same alternative.

use asap_frontend_sil::{parse_intents, ExclusiveChoice, Intent, IntentQuery, SilError};
use asap_types::workload::QueryLanguage;

/// The example, all SQL: q1 binds the top users over the last `$W`, q3
/// counts their flows by host over the same `$W`.
const DDOS: &str = "
INTENT ddos EVERY 10s;
$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: ($U) := KEYS ~100 SELECT user, count(*) AS c FROM flows
    WHERE ts > $now - $W GROUP BY user ORDER BY c DESC LIMIT 100 REQUIRE EXACT;
q3: SELECT host, count(*) AS c FROM flows
    WHERE user IN $U AND ts > $now - $W GROUP BY host REQUIRE EXACT;
";

/// The PromQL variant: `$W` as a range selector's duration.
const DDOS_PROMQL: &str = r#"
INTENT ddos EVERY 10s;
$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: ($H) := KEYS ~100 PROMQL topk(100, sum by (host) (rate(flows_total[$W])))
    REQUIRE EXACT;
"#;

fn one(text: &str) -> Intent {
    let mut intents = parse_intents(text).expect("a well-formed intent");
    assert_eq!(intents.len(), 1);
    intents.remove(0)
}

fn error(text: &str) -> SilError {
    parse_intents(text).expect_err("an ill-formed intent")
}

fn query<'a>(intent: &'a Intent, query_id: &str) -> &'a IntentQuery {
    intent
        .queries
        .iter()
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no {query_id}"))
}

fn alternative(written: &str, index: usize, probability: f64) -> Option<ExclusiveChoice> {
    Some(ExclusiveChoice {
        choice_query_id: written.into(),
        choice_variable: Some("W".into()),
        alternative_index: index,
        probability,
    })
}

/// The declaration is kept, each reader is one query per alternative
/// (`q1#0`, `q1#1`, `q3#0`, `q3#1`) naming the choice variable, and `$W`
/// is written in each language: an SQL `INTERVAL` of whole seconds, a
/// PromQL duration as declared.
#[test]
fn a_declared_choice_parses_and_is_read_by_name() {
    let intent = one(DDOS);
    assert_eq!(
        intent.declared_choices,
        vec![(
            "W".to_string(),
            vec![("5m".to_string(), 0.6), ("1h".to_string(), 0.4)]
        )]
    );
    let ids: Vec<&str> = intent.queries.iter().map(|q| q.query_id.as_str()).collect();
    assert_eq!(ids, ["q1#0", "q1#1", "q3#0", "q3#1"]);
    for (id, written, index, probability, interval) in [
        ("q1#0", "q1", 0, 0.6, "INTERVAL '300 seconds'"),
        ("q1#1", "q1", 1, 0.4, "INTERVAL '3600 seconds'"),
        ("q3#0", "q3", 0, 0.6, "INTERVAL '300 seconds'"),
        ("q3#1", "q3", 1, 0.4, "INTERVAL '3600 seconds'"),
    ] {
        let q = query(&intent, id);
        assert_eq!(
            q.exclusive_choice,
            alternative(written, index, probability),
            "{id}"
        );
        assert!(
            q.text_template.contains(&format!("ts > $now - {interval}")),
            "{id}: {}",
            q.text_template
        );
        // `$W` is no free variable: only `$U` (q3) is.
        assert!(
            q.free_variables
                .iter()
                .all(|free_variable| free_variable.variable == "U"),
            "{id}"
        );
    }

    let promql = one(DDOS_PROMQL);
    let q1 = query(&promql, "q1#1");
    assert_eq!(q1.language, QueryLanguage::PromQL);
    assert!(
        q1.text_template.contains("rate(flows_total[1h])"),
        "{}",
        q1.text_template
    );
}

/// A declaration may follow its readers.
#[test]
fn a_declaration_after_its_reader_is_found() {
    let moved = DDOS.replace("$W := {5m: 0.6, 1h: 0.4};\n", "") + "$W := {5m: 0.6, 1h: 0.4};\n";
    assert_eq!(one(&moved).queries, one(DDOS).queries);
}

/// An in-place choice is unchanged: its alternatives name no
/// variable, and the intent declares none.
#[test]
fn in_place_choices_are_unchanged() {
    let intent = one(
        "INTENT w EVERY 10s;
q5: SELECT host, sum(bytes) FROM flows
    WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4} GROUP BY host REQUIRE EXACT;",
    );
    assert!(intent.declared_choices.is_empty());
    assert_eq!(
        query(&intent, "q5#1").exclusive_choice,
        Some(ExclusiveChoice {
            choice_query_id: "q5".into(),
            choice_variable: None,
            alternative_index: 1,
            probability: 0.4,
        })
    );
}

/// A one-query intent declaring `declaration` and reading `$W` in `query`.
fn with_declaration(declaration: &str, query: &str) -> String {
    format!("INTENT ddos EVERY 10s;\n{declaration}\n{query}")
}

const READER: &str =
    "q1 EVERY 10s: SELECT count(*) AS n FROM flows WHERE ts > $now - $W REQUIRE EXACT;";

/// Each ill-formed declaration or use fails with its named error.
#[test]
fn named_choice_errors_are_named() {
    let declaration = |message: &str| SilError::InvalidChoiceDeclaration {
        variable: "W".into(),
        message: message.into(),
    };
    let invalid = |text: &str| match error(text) {
        SilError::InvalidChoiceDeclaration { variable, message } => (variable, message),
        other => panic!("{text}: {other:?}"),
    };
    assert_eq!(
        error(&with_declaration(
            "$W := {5m: 0.6, 1h: 0.4};\n$W := {5m: 1.0};",
            READER
        )),
        declaration("declared twice")
    );
    for bad in [
        "$W := {5m: 0.7, 1h: 0.4};",
        "$W := {5m: 1.5};",
        "$W := {5m: -0.1, 1h: 0.4};",
        "$W := {5m: 0, 1h: 0};",
        "$W := {5m: x};",
        "$W := {5m: 0.5, 10: 0.5};",
        "$W := {abc: 1.0};",
        "$W := {5m: 0.5, 300s: 0.5};",
        "$W := {10: 0.5, 10.0: 0.5};",
        "$W := {0s: 1.0};",
        "$W := {inf: 1.0};",
        "$W := {NaN: 1.0};",
    ] {
        let (variable, message) = invalid(&with_declaration(bad, READER));
        assert_eq!(variable, "W", "{bad}");
        assert!(!message.is_empty(), "{bad}");
    }
    assert_eq!(
        error(&with_declaration(
            "$W := {5m: 0.6, 1h: 0.4};",
            "q1 EVERY 10s: ($W) := SELECT max(host) AS h FROM flows REQUIRE EXACT;"
        )),
        SilError::VariableBoundTwice {
            variable: "W".into(),
            first: "the declaration".into(),
            second: "q1".into(),
        }
    );
    for row_position in [
        "q1 EVERY 10s: SELECT count(*) AS n FROM flows WHERE host IN $W REQUIRE EXACT;",
        "q1 EVERY 10s: SELECT count(*) AS n FROM flows WHERE bytes > $W REQUIRE EXACT;",
    ] {
        assert!(
            matches!(
                error(&with_declaration("$W := {5m: 0.6, 1h: 0.4};", row_position)),
                SilError::InvalidChoice { ref query_id, .. } if query_id == "q1"
            ),
            "{row_position}"
        );
    }
    assert!(matches!(
        error(&with_declaration("$now := {5m: 1.0};", READER)),
        SilError::ReservedVariable { .. }
    ));
    // Readers of one choice on two clocks cannot take one alternative per
    // round.
    assert!(matches!(
        error(&with_declaration(
            "$W := {5m: 0.6, 1h: 0.4};",
            &format!("{READER}\nq2 EVERY 1m: SELECT count(*) AS n FROM flows WHERE ts > $now - $W REQUIRE EXACT;")
        )),
        SilError::InvalidChoice { ref query_id, .. } if query_id == "q2"
    ));
    // Inside an IN list too.
    assert!(matches!(
        error(&with_declaration(
            "$W := {5m: 0.6, 1h: 0.4};",
            "q1 EVERY 10s: SELECT count(*) AS n FROM flows WHERE bytes IN ($W, 3) REQUIRE EXACT;"
        )),
        SilError::InvalidChoice { ref query_id, .. } if query_id == "q1"
    ));
    // Undeclared, `$W` is a free variable in a non-constant position.
    assert_eq!(
        error(&with_declaration("", READER)),
        SilError::FreeVariableInNonConstantPosition {
            query_id: "q1".into(),
            variable: "W".into(),
        }
    );
}

/// A choice in an arithmetic expression that is compared is not a row
/// position: `$now - $W < ts` reads `$W` as a value. A day or week unit is
/// named as unsupported.
#[test]
fn a_choice_inside_a_compared_expression_is_a_value() {
    let intent = one(&with_declaration(
        "$W := {5m: 0.6, 1h: 0.4};",
        "q1 EVERY 10s: SELECT count(*) AS n FROM flows WHERE $now - $W < ts REQUIRE EXACT;",
    ));
    assert!(query(&intent, "q1#0")
        .text_template
        .contains("$now - INTERVAL '300 seconds' < ts"));
    match error(&with_declaration("$W := {1d: 1.0};", READER)) {
        SilError::InvalidChoiceDeclaration { message, .. } => {
            assert!(
                message.contains("1d") && message.contains("ms, s, m or h"),
                "{message}"
            )
        }
        other => panic!("{other:?}"),
    }
}

/// A query reading a named choice and another choice (in place, or a
/// second named one) is refused in v1: one query is one alternative of one
/// choice.
#[test]
fn mixing_a_named_and_an_in_place_choice_is_refused() {
    for query in [
        "q1 EVERY 10s: SELECT {count: 0.5, approx_distinct: 0.5}(dst) FROM flows WHERE ts > $now - $W REQUIRE EXACT;",
        "q1 EVERY 10s: SELECT dst FROM flows WHERE ts > $now - $W LIMIT $K REQUIRE EXACT;",
    ] {
        let text = with_declaration("$W := {5m: 0.6, 1h: 0.4};\n$K := {10: 0.5, 100: 0.5};", query);
        assert!(
            matches!(error(&text), SilError::InvalidChoice { ref query_id, .. } if query_id == "q1"),
            "{query}"
        );
    }
}
