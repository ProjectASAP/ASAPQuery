//! SIL parse and check: the grammar, the hole positions and the
//! well-formedness rules (one binder per variable, acyclic dependencies,
//! holes only from query outputs and only in constant positions).

use std::collections::BTreeMap;

use asap_frontend_sil::{parse_intents, HolePosition, Intent, SilError};
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};

/// The contract's two-query drill-down: q1 binds the top hosts, q2 counts
/// users over them.
const TRIAGE: &str = "
INTENT triage EVERY 10s;
q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10
    REQUIRE ERROR rank <= 0.01 DELTA 0.05, LATENCY <= 50ms;
q2: SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user
    REQUIRE EXACT, LATENCY <= 100ms;
GROUP (q1, q2) LATENCY <= 150ms;
";

fn one(text: &str) -> Intent {
    let mut intents = parse_intents(text).expect("a well-formed intent");
    assert_eq!(intents.len(), 1);
    intents.remove(0)
}

fn error(text: &str) -> SilError {
    parse_intents(text).expect_err("an ill-formed intent")
}

/// An intent of `queries` (each a full `id: … REQUIRE …;` statement).
fn intent(queries: &str) -> String {
    format!("INTENT t EVERY 10s;\n{queries}")
}

/// Every field of the grammar lands in its place: round interval, binders,
/// holes, accuracy, latency, default rate, group.
#[test]
fn parses_a_two_query_intent() {
    let intent = one(TRIAGE);
    assert_eq!(intent.name, "triage");
    assert_eq!(intent.round_interval_ms, Some(10_000));
    let ids: Vec<_> = intent.queries.iter().map(|q| q.query_id.as_str()).collect();
    assert_eq!(ids, ["q1", "q2"]);
    let (q1, q2) = (&intent.queries[0], &intent.queries[1]);
    assert_eq!(q1.output_variables, [Some("Y".to_string()), None]);
    assert!(q1.holes.is_empty(), "$now is not a variable hole");
    assert_eq!(
        q1.accuracy,
        AccuracyTarget::max_error(0.01)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::Rank)
    );
    assert_eq!(q1.max_latency_ms, Some(50.0));
    assert!(q1.sql_template.trim_start().starts_with("SELECT host"));
    assert!(q1.sql_template.trim_end().ends_with("LIMIT 10"));
    assert!(q2.output_variables.is_empty());
    assert_eq!(q2.holes.len(), 1);
    assert_eq!(q2.holes[0].variable, "Y");
    assert_eq!(q2.holes[0].position, HolePosition::InList);
    assert_eq!(&q2.sql_template[q2.holes[0].byte_range.clone()], "$Y");
    assert_eq!(q2.accuracy, AccuracyTarget::exact());
    assert_eq!(q2.max_latency_ms, Some(100.0));
    assert_eq!(q2.trigger_rate, 1.0);
    // q1 takes the intent's interval; q2, reading $Y, runs on q1's clock.
    assert_eq!(
        (q1.round_interval_ms, q2.round_interval_ms),
        (10_000, 10_000)
    );
    assert_eq!(intent.group_latency_bounds.len(), 1);
    assert_eq!(intent.group_latency_bounds[0].query_ids, ["q1", "q2"]);
    assert_eq!(intent.group_latency_bounds[0].max_latency_ms, 150.0);
}

/// Trigger, KEYS and accuracy metric spellings.
#[test]
fn parses_trigger_keys_and_metrics() {
    let intent = one(&intent(
        "q1: ($Y) := KEYS ~50 SELECT host FROM flows GROUP BY host REQUIRE ERROR abs <= 2 DELTA 0.1;
         q2: WITH RATE 0.25 SELECT count(*) FROM auth WHERE host IN $Y
             REQUIRE ERROR rel <= 0.05;",
    ));
    let (q1, q2) = (&intent.queries[0], &intent.queries[1]);
    assert_eq!(q1.declared_result_rows, Some(50));
    assert_eq!(
        q1.accuracy,
        AccuracyTarget::max_error(2.0)
            .failure_probability(0.1)
            .accuracy_metric(AccuracyMetric::ABSOLUTE)
    );
    assert_eq!(q2.trigger_rate, 0.25);
    assert_eq!(
        q2.accuracy,
        AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative)
    );
    assert_eq!(q2.max_latency_ms, None);
}

/// A round runs a query after the queries binding what it reads, whatever
/// the source order.
#[test]
fn round_order_is_topological() {
    let intent = one(&intent(
        "q2: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;
         q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;",
    ));
    let ids: Vec<_> = intent.queries.iter().map(|q| q.query_id.as_str()).collect();
    assert_eq!(ids, ["q1", "q2"]);
}

#[test]
fn rejects_a_cycle() {
    let error = error(&intent(
        "q1: ($A) := SELECT host FROM flows WHERE host IN $B REQUIRE EXACT;
         q2: ($B) := SELECT host FROM auth WHERE host IN $A REQUIRE EXACT;",
    ));
    let SilError::Cycle { mut queries, .. } = error else {
        panic!("{error:?}")
    };
    queries.sort();
    assert_eq!(queries, ["q1", "q2"]);
}

#[test]
fn rejects_a_query_reading_its_own_output() {
    assert!(matches!(
        error(&intent(
            "q1: ($A) := SELECT host FROM flows WHERE host IN $A REQUIRE EXACT;"
        )),
        SilError::Cycle { .. }
    ));
}

#[test]
fn rejects_an_unbound_variable() {
    assert_eq!(
        error(&intent(
            "q1: SELECT count(*) FROM auth WHERE host IN $Z REQUIRE EXACT;"
        )),
        SilError::UnboundVariable {
            query_id: "q1".into(),
            variable: "Z".into()
        }
    );
}

#[test]
fn rejects_a_variable_bound_twice() {
    assert_eq!(
        error(&intent(
            "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
             q2: ($Y) := SELECT host FROM auth GROUP BY host REQUIRE EXACT;"
        )),
        SilError::VariableBoundTwice {
            variable: "Y".into(),
            first: "q1".into(),
            second: "q2".into()
        }
    );
}

/// Only data is templated: a hole in LIMIT, the select list, GROUP BY, a
/// function argument or arithmetic is refused.
#[test]
fn rejects_holes_in_non_constant_positions() {
    let binder = "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;\n";
    for query in [
        "SELECT host FROM auth LIMIT $Y",
        "SELECT $Y FROM auth",
        "SELECT count(*) FROM auth GROUP BY $Y",
        "SELECT approx_percentile_cont(bytes, $Y) FROM auth",
        "SELECT count(*) FROM auth WHERE $Y + 1 > bytes",
    ] {
        let text = intent(&format!("{binder}q2: {query} REQUIRE EXACT;"));
        assert_eq!(
            error(&text),
            SilError::HoleInNonConstantPosition {
                query_id: "q2".into(),
                variable: "Y".into()
            },
            "{query}"
        );
    }
}

/// No client parameters: a PARAM declaration is refused, and a hole no
/// query binds is unbound.
#[test]
fn rejects_a_client_parameter() {
    assert_eq!(
        error("INTENT t EVERY 10s;\nPARAM $theta IN [0, inf);\nq1: SELECT count(*) FROM auth REQUIRE EXACT;"),
        SilError::ClientParameterNotSupported {
            variable: "theta".into()
        }
    );
    assert_eq!(
        error(&intent(
            "q1: SELECT host FROM flows GROUP BY host HAVING count(*) > $theta REQUIRE EXACT;"
        )),
        SilError::UnboundVariable {
            query_id: "q1".into(),
            variable: "theta".into()
        }
    );
}

#[test]
fn rejects_binding_now() {
    assert!(matches!(
        error(&intent(
            "q1: ($now) := SELECT max(ts) FROM flows REQUIRE EXACT;"
        )),
        SilError::ReservedVariable { .. }
    ));
}

/// `'$Y'` is a string, not a hole.
#[test]
fn a_dollar_inside_a_string_is_not_a_hole() {
    let intent = one(&intent(
        "q1: SELECT count(*) FROM auth WHERE note = '$Y and REQUIRE' REQUIRE EXACT;",
    ));
    assert!(intent.queries[0].holes.is_empty());
    assert!(intent.queries[0].sql_template.contains("'$Y and REQUIRE'"));
}

/// Either side of a comparison is a scalar position.
#[test]
fn comparison_hole_is_scalar_position() {
    let intent = one(&intent(
        "q1: ($T) := SELECT max(bytes) FROM flows REQUIRE EXACT;
         q2: SELECT count(*) FROM flows WHERE bytes > $T AND $T <= bytes REQUIRE EXACT;",
    ));
    let positions: Vec<_> = intent.queries[1].holes.iter().map(|h| h.position).collect();
    assert_eq!(
        positions,
        [HolePosition::Comparison, HolePosition::Comparison]
    );
    assert_eq!(intent.queries[1].input_variables(), ["T"]);
}

#[test]
fn rejects_bad_rates_when_without_rate_and_bad_groups() {
    let binder = "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;\n";
    for trigger in ["WITH RATE 0", "WITH RATE 1.5", "WHEN busy"] {
        let text = intent(&format!(
            "{binder}q2: {trigger} SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;"
        ));
        assert!(
            matches!(error(&text), SilError::InvalidTrigger { .. }),
            "{trigger}"
        );
    }
    let text = intent(&format!("{binder}GROUP (q1, q9) LATENCY <= 5ms;"));
    assert!(matches!(error(&text), SilError::InvalidGroup { .. }));
    let text = intent(&format!("{binder}GROUP () LATENCY <= 5ms;"));
    assert!(matches!(error(&text), SilError::InvalidGroup { .. }));
}

#[test]
fn rejects_a_duplicate_query_id() {
    assert!(matches!(
        error(&intent(
            "q1: SELECT 1 REQUIRE EXACT;\nq1: SELECT 2 REQUIRE EXACT;"
        )),
        SilError::DuplicateQueryId { .. }
    ));
}

/// Durations take ms, s, m and h.
#[test]
fn durations_take_their_units() {
    for (text, ms) in [
        ("250ms", 250),
        ("10s", 10_000),
        ("2m", 120_000),
        ("1h", 3_600_000),
    ] {
        let intent = one(&format!(
            "INTENT t EVERY {text};\nq1: SELECT 1 REQUIRE EXACT;"
        ));
        assert_eq!(intent.round_interval_ms, Some(ms), "{text}");
        assert_eq!(intent.queries[0].round_interval_ms, ms, "{text}");
    }
}

/// `$now` becomes `now()`, an IN hole a parenthesized list, a comparison
/// hole its one literal; nothing else of the text changes.
#[test]
fn sql_with_placeholders_substitutes_in_lists_comparisons_and_now() {
    let intent = one(&intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q0: ($T) := SELECT max(bytes) FROM flows REQUIRE EXACT;
         q2: SELECT count(*) FROM auth WHERE host IN $Y AND bytes > $T AND ts > $now - INTERVAL '1 minute' REQUIRE EXACT;",
    ));
    let q2 = intent.queries.iter().find(|q| q.query_id == "q2").unwrap();
    let placeholders = BTreeMap::from([
        (
            "Y".to_string(),
            vec!["'a'".to_string(), "'b'".into(), "'c'".into()],
        ),
        ("T".to_string(), vec!["-1e300".to_string()]),
    ]);
    assert_eq!(
        q2.sql_with_placeholders(&placeholders).trim(),
        "SELECT count(*) FROM auth WHERE host IN ('a', 'b', 'c') AND bytes > -1e300 AND ts > now() - INTERVAL '1 minute'"
    );
}

/// Two intents in one program are two rounds.
#[test]
fn parses_several_intents() {
    let intents = parse_intents(
        "INTENT a EVERY 10s;\nq1: SELECT 1 REQUIRE EXACT;\nINTENT b EVERY 1m;\nq2: SELECT 2 REQUIRE EXACT;",
    )
    .unwrap();
    let rounds: Vec<_> = intents
        .iter()
        .map(|i| {
            (
                i.name.as_str(),
                i.queries[0].round_interval_ms,
                i.queries.len(),
            )
        })
        .collect();
    assert_eq!(rounds, [("a", 10_000, 1), ("b", 60_000, 1)]);
}

/// The lightcone keeps everything but the hole's conjunct, keyed by the hole's
/// column; it is defined only for one IN-list hole.
#[test]
fn lightcone_drops_the_hole_and_keys_by_its_column() {
    let intent = one(&intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q3: SELECT host, count(*) FROM auth WHERE host IN $Y GROUP BY host REQUIRE EXACT;
         q4: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;
         q5: SELECT count(*) FROM auth WHERE host NOT IN $Y REQUIRE EXACT;",
    ));
    let lightcone = |id: &str| {
        intent
            .queries
            .iter()
            .find(|q| q.query_id == id)
            .unwrap()
            .lightcone_sql()
    };
    assert_eq!(
        lightcone("q2").as_deref(),
        Some("SELECT host, user, count(*) AS c FROM auth WHERE ts > now() - INTERVAL '10 minutes' GROUP BY host, user")
    );
    assert_eq!(
        lightcone("q3").as_deref(),
        Some("SELECT host, count(*) FROM auth GROUP BY host")
    );
    assert_eq!(
        lightcone("q4").as_deref(),
        Some("SELECT host, count(*) FROM auth GROUP BY host")
    );
    assert_eq!(lightcone("q5"), None);
    assert_eq!(lightcone("q1"), None);
}

/// A select item's output name is its alias or its column.
#[test]
fn result_column_names_are_aliases_or_columns() {
    let intent = one(&intent(
        "q1: ($Y, _, _) := SELECT f.host, count(*) AS c, max(bytes) FROM flows f GROUP BY f.host REQUIRE EXACT;",
    ));
    assert_eq!(
        intent.queries[0].result_column_names(),
        [Some("host".to_string()), Some("c".to_string()), None]
    );
}

// ---- Per-query intervals (clocks) ----

/// The contract's example: q1 and q3 read no variable and each run on
/// their own interval; q2 (and q4 below it) read variables and run on
/// q1's clock. The intent gives no default.
const CLOCKS: &str = "
INTENT triage;
q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host HAVING count(*) > 1000
    ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
q2: ($U, _) := WITH RATE 0.1 SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y GROUP BY user ORDER BY c DESC LIMIT 3 REQUIRE EXACT;
q3 EVERY 60s: SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host REQUIRE EXACT;
q4: SELECT dst, count(*) FROM flows WHERE user IN $U GROUP BY dst REQUIRE EXACT;
GROUP (q1, q2) LATENCY <= 150ms;
";

fn interval_of(intent: &Intent, query_id: &str) -> u64 {
    intent
        .queries
        .iter()
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no query {query_id}"))
        .round_interval_ms
}

/// P1: an independent query runs on its own `EVERY`; a dependent query
/// (directly or through another dependent) on its upstream's.
#[test]
fn independent_queries_have_their_own_interval() {
    let intent = one(CLOCKS);
    assert_eq!(intent.round_interval_ms, None);
    let intervals: Vec<_> = ["q1", "q2", "q3", "q4"]
        .iter()
        .map(|id| interval_of(&intent, id))
        .collect();
    assert_eq!(intervals, [10_000, 10_000, 60_000, 10_000]);
}

/// P2: the intent's `EVERY` is the default of an independent query that
/// gives none.
#[test]
fn intent_every_is_the_default_for_independent_queries() {
    let intent = one(&intent(
        "q1: SELECT count(*) FROM flows REQUIRE EXACT;
         q3 EVERY 1m: SELECT count(*) FROM auth REQUIRE EXACT;",
    ));
    assert_eq!(interval_of(&intent, "q1"), 10_000);
    assert_eq!(interval_of(&intent, "q3"), 60_000);
}

/// P3: an independent query needs an interval, its own or the intent's.
#[test]
fn rejects_an_independent_query_without_an_interval() {
    let error = error("INTENT t;\nq1: SELECT count(*) FROM flows REQUIRE EXACT;");
    assert!(
        matches!(&error, SilError::InvalidInterval { query_id, .. } if query_id == "q1"),
        "{error:?}"
    );
}

/// P4: a dependent query runs on its upstream's clock and takes no
/// interval of its own.
#[test]
fn rejects_an_interval_on_a_dependent_query() {
    let error = error(&intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2 EVERY 10s: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;",
    ));
    assert!(
        matches!(&error, SilError::InvalidInterval { query_id, .. } if query_id == "q2"),
        "{error:?}"
    );
}

/// P5: a trigger rate is the chance a dependent query is triggered; an
/// independent query is always run, so a rate there is refused.
#[test]
fn rejects_a_rate_on_an_independent_query() {
    let error = error(&intent(
        "q1: WITH RATE 0.5 SELECT count(*) FROM flows REQUIRE EXACT;",
    ));
    assert!(
        matches!(&error, SilError::InvalidTrigger { query_id, .. } if query_id == "q1"),
        "{error:?}"
    );
}

/// P6: a query reading variables of queries on different intervals has no
/// one clock to run on.
#[test]
fn rejects_upstreams_on_different_intervals() {
    let error = error(
        "INTENT t;
         q1 EVERY 10s: ($A) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2 EVERY 60s: ($B) := SELECT user FROM auth GROUP BY user REQUIRE EXACT;
         q3: SELECT count(*) FROM auth WHERE host IN $A AND user IN $B REQUIRE EXACT;",
    );
    assert!(
        matches!(&error, SilError::InvalidInterval { query_id, .. } if query_id == "q3"),
        "{error:?}"
    );
}

/// P7: a group latency is measured within one round, so its queries must
/// run on one clock.
#[test]
fn rejects_a_group_across_clocks() {
    let error = error(&format!("{CLOCKS}GROUP (q1, q3) LATENCY <= 100ms;"));
    assert!(matches!(error, SilError::InvalidGroup { .. }), "{error:?}");
}

/// P8: `WHEN` is gone: the upstream query's WHERE/HAVING/LIMIT decides
/// whether it binds anything, and an empty binding does not trigger the
/// dependent query.
#[test]
fn rejects_when() {
    let error = error(&intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2: WHEN busy WITH RATE 0.5 SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;",
    ));
    match &error {
        SilError::InvalidTrigger { message, .. } => {
            assert!(message.contains("upstream"), "{message}")
        }
        other => panic!("{other:?}"),
    }
}

/// The alternatives' (query id, probability, SQL) of `intent`'s queries.
fn alternatives(intent: &Intent) -> Vec<(String, f64, String)> {
    intent
        .queries
        .iter()
        .map(|q| {
            let choice = q.exclusive_choice.as_ref().expect("an alternative");
            assert_eq!(
                q.query_id,
                format!("{}#{}", choice.choice_query_id, choice.alternative_index)
            );
            (
                q.query_id.clone(),
                choice.probability,
                q.sql_template.clone(),
            )
        })
        .collect()
}

/// An aggregate choice `{count: 0.4, approx_distinct: 0.6}(dst)` is two
/// alternative queries `q1#0` and `q1#1`, the choice replaced by each
/// alternative, each with its probability and the query's requirements.
#[test]
fn an_aggregate_choice_lowers_to_one_query_per_alternative() {
    let intent = one(&intent(
        "q1: SELECT host, {count: 0.4, approx_distinct: 0.6}(dst) AS v FROM flows GROUP BY host
             REQUIRE ERROR rel <= 0.05 DELTA 0.01, LATENCY <= 50ms;",
    ));
    assert_eq!(
        alternatives(&intent),
        [
            (
                "q1#0".to_string(),
                0.4,
                "SELECT host, count(dst) AS v FROM flows GROUP BY host".to_string()
            ),
            (
                "q1#1".to_string(),
                0.6,
                "SELECT host, approx_distinct(dst) AS v FROM flows GROUP BY host".to_string()
            ),
        ]
    );
    for query in &intent.queries {
        assert_eq!(
            query.exclusive_choice.as_ref().unwrap().choice_query_id,
            "q1"
        );
        assert_eq!(query.max_latency_ms, Some(50.0));
        assert_eq!(
            query.accuracy,
            AccuracyTarget::max_error(0.05)
                .failure_probability(0.01)
                .accuracy_metric(AccuracyMetric::Relative)
        );
    }
}

/// A choice in a constant position (`{0.5: 0.3, 0.99: 0.7}`), an
/// alternative with commas inside parentheses, and a second choice in one
/// query: every combination, its probability the product.
#[test]
fn constant_choices_combine_and_alternatives_may_hold_commas() {
    let intent = one(&intent(
        "q1: SELECT host, approx_percentile_cont(bytes, {0.5: 0.3, 0.99: 0.7}) AS v FROM flows
             WHERE ts > $now - {INTERVAL '1 minute': 0.5, INTERVAL '1 hour': 0.5} GROUP BY host
             REQUIRE EXACT;
         q2: SELECT {count(DISTINCT dst): 0.25, approx_percentile_cont(bytes, 0.9): 0.75} FROM flows
             REQUIRE EXACT;",
    ));
    let got = alternatives(&intent);
    assert_eq!(got.len(), 6);
    let q1: Vec<_> = got
        .iter()
        .filter(|(id, ..)| id.starts_with("q1#"))
        .collect();
    let probabilities: Vec<f64> = q1.iter().map(|(_, p, _)| *p).collect();
    assert_eq!(probabilities, [0.15, 0.15, 0.35, 0.35]);
    assert!(
        q1[0].2.contains("approx_percentile_cont(bytes, 0.5)"),
        "{}",
        q1[0].2
    );
    assert!(
        q1[0].2.contains("$now - INTERVAL '1 minute'"),
        "{}",
        q1[0].2
    );
    assert!(q1[1].2.contains("$now - INTERVAL '1 hour'"), "{}", q1[1].2);
    assert!(
        q1[2].2.contains("approx_percentile_cont(bytes, 0.99)"),
        "{}",
        q1[2].2
    );
    let q2: Vec<_> = got
        .iter()
        .filter(|(id, ..)| id.starts_with("q2#"))
        .collect();
    assert_eq!(q2[0].2, "SELECT count(DISTINCT dst) FROM flows");
    assert_eq!(
        q2[1].2,
        "SELECT approx_percentile_cont(bytes, 0.9) FROM flows"
    );
}

/// An alternative with probability 0 is never asked and not planned; a
/// choice with one alternative left is still marked.
#[test]
fn an_alternative_never_asked_is_dropped() {
    let intent = one(&intent(
        "q1: SELECT {count: 0, sum: 1}(bytes) FROM flows REQUIRE EXACT;",
    ));
    assert_eq!(
        alternatives(&intent),
        [(
            "q1#0".to_string(),
            1.0,
            "SELECT sum(bytes) FROM flows".to_string()
        )]
    );
}

/// A dependent query may carry a choice: each alternative reads the
/// variable and keeps the query's trigger rate.
#[test]
fn a_dependent_query_may_carry_a_choice() {
    let intent = one(&intent(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: WITH RATE 0.5 SELECT {count: 0.5, sum: 0.5}(bytes) FROM auth WHERE host IN $Y REQUIRE EXACT;",
    ));
    let dependents: Vec<_> = intent
        .queries
        .iter()
        .filter(|q| q.query_id.starts_with("q2#"))
        .collect();
    assert_eq!(dependents.len(), 2);
    for query in dependents {
        assert_eq!(query.trigger_rate, 0.5);
        assert_eq!(query.input_variables(), ["Y"]);
        assert_eq!(query.holes.len(), 1);
    }
}

/// Refused: probabilities adding to more than 1, a probability that is
/// not a number in [0, 1], no alternative asked, a choice in a query that
/// binds variables (which alternative's result would bind them), and a
/// group over a query with a choice (only one alternative runs a round).
#[test]
fn ill_formed_choices_are_refused() {
    for text in [
        "q1: SELECT {count: 0.6, sum: 0.6}(bytes) FROM flows REQUIRE EXACT;",
        "q1: SELECT {count: 1.5}(bytes) FROM flows REQUIRE EXACT;",
        "q1: SELECT {count: -0.5, sum: 0.5}(bytes) FROM flows REQUIRE EXACT;",
        "q1: SELECT {count: 0}(bytes) FROM flows REQUIRE EXACT;",
        "q1: ($Y) := SELECT {max: 0.5, min: 0.5}(host) AS h FROM flows REQUIRE EXACT;",
    ] {
        assert!(
            matches!(error(&intent(text)), SilError::InvalidChoice { .. }),
            "{text}: {:?}",
            parse_intents(&intent(text))
        );
    }
    for text in [
        "q1: SELECT {count 0.5, sum: 0.5}(bytes) FROM flows REQUIRE EXACT;",
        "q1: SELECT {count: 0.5, sum: 0.5(bytes) FROM flows REQUIRE EXACT;",
    ] {
        assert!(
            matches!(error(&intent(text)), SilError::Syntax { .. }),
            "{text}: {:?}",
            parse_intents(&intent(text))
        );
    }
    assert!(matches!(
        error(&intent(
            "q1: SELECT {count: 0.5, sum: 0.5}(bytes) FROM flows REQUIRE EXACT;
             q2: SELECT count(*) FROM auth REQUIRE EXACT;
             GROUP (q1, q2) LATENCY <= 10ms;"
        )),
        SilError::InvalidGroup { .. }
    ));
}

/// A query with a choice keeps its written id: another query with that id
/// is refused, as for queries without choices.
#[test]
fn a_choice_query_and_a_plain_query_may_not_share_an_id() {
    let text = intent(
        "q1: SELECT count(*) FROM flows REQUIRE EXACT;
         q1: SELECT {count: 0.5, sum: 0.5}(bytes) FROM flows REQUIRE EXACT;",
    );
    assert!(
        matches!(error(&text), SilError::DuplicateQueryId { ref query_id } if query_id == "q1"),
        "{:?}",
        parse_intents(&text)
    );
}

/// A free GROUP BY: one choice written in the select list and in GROUP BY
/// (the same text) is one free variable, taking the same alternative in
/// both places; an alternative in parentheses is substituted without them,
/// so a key list may hold commas.
#[test]
fn a_free_group_by_is_one_choice_written_twice() {
    let intent = one(&intent(
        "q1: SELECT {region: 0.5, (region, service): 0.3, (service, endpoint): 0.2}, sum(bytes) AS b
             FROM flows GROUP BY {region: 0.5, (region, service): 0.3, (service, endpoint): 0.2}
             REQUIRE EXACT;",
    ));
    assert_eq!(
        alternatives(&intent),
        [
            (
                "q1#0".to_string(),
                0.5,
                "SELECT region, sum(bytes) AS b\n             FROM flows GROUP BY region".to_string()
            ),
            (
                "q1#1".to_string(),
                0.3,
                "SELECT region, service, sum(bytes) AS b\n             FROM flows GROUP BY region, service"
                    .to_string()
            ),
            (
                "q1#2".to_string(),
                0.2,
                "SELECT service, endpoint, sum(bytes) AS b\n             FROM flows GROUP BY service, endpoint"
                    .to_string()
            ),
        ]
    );
}

/// A free window range over a declared set: one alternative per range,
/// combined with a free aggregate (two different choices) as a product.
#[test]
fn a_free_window_combines_with_a_free_aggregate() {
    let intent = one(&intent(
        "q1: SELECT host, {count: 0.5, approx_distinct: 0.5}(dst) AS v FROM flows
             WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.3, INTERVAL '6 hours': 0.1}
             GROUP BY host REQUIRE EXACT;",
    ));
    let got = alternatives(&intent);
    assert_eq!(got.len(), 6);
    assert!(got[0].2.contains("count(dst)") && got[0].2.contains("INTERVAL '5 minutes'"));
    assert!(got[5].2.contains("approx_distinct(dst)") && got[5].2.contains("INTERVAL '6 hours'"));
    assert!((got[0].1 - 0.3).abs() < 1e-12 && (got[5].1 - 0.05).abs() < 1e-12);
}

/// The same items with different probabilities are two choices only if
/// their text differs; a free variable written twice with different
/// probabilities is refused rather than combined.
#[test]
fn one_free_variable_written_with_different_probabilities_is_refused() {
    let text = intent(
        "q1: SELECT {region: 0.5, service: 0.5}, sum(bytes) FROM flows
             GROUP BY {region: 0.6, service: 0.4} REQUIRE EXACT;",
    );
    assert!(
        matches!(error(&text), SilError::InvalidChoice { .. }),
        "{:?}",
        parse_intents(&text)
    );
}

/// Malformed or comment-only input is a `SilError`, never a panic: a
/// comment after the last statement, a group without its `)`, and a
/// group whose ids are not separated by commas.
#[test]
fn malformed_statements_are_errors_not_panics() {
    let binder = "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;\n";
    let trailing_comment = intent(&format!("{binder}-- the end\n"));
    assert_eq!(one(&trailing_comment).queries.len(), 1);
    let comment_only_statement = intent(&format!("-- nothing here;\n{binder}"));
    assert_eq!(one(&comment_only_statement).queries.len(), 1);
    for group in [
        "GROUP (q1, q2 LATENCY <= 15ms;",
        "GROUP (q1 q2) LATENCY <= 15ms;",
    ] {
        let text = intent(&format!(
            "{binder}q2: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;\n{group}"
        ));
        assert!(
            matches!(error(&text), SilError::Syntax { .. }),
            "{group}: {:?}",
            parse_intents(&text)
        );
    }
}

/// A group naming one query twice is refused as a group, before planning.
#[test]
fn rejects_a_group_naming_a_query_twice() {
    let text = intent(
        "q1: SELECT count(*) FROM flows REQUIRE EXACT;
         GROUP (q1, q1) LATENCY <= 15ms;",
    );
    assert!(
        matches!(error(&text), SilError::InvalidGroup { .. }),
        "{:?}",
        parse_intents(&text)
    );
}

/// The lightcone is defined only for a hole in the top-level WHERE: a hole
/// in HAVING has none (and building it does not panic).
#[test]
fn a_hole_in_having_has_no_lightcone() {
    let intent = one(&intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2: SELECT host, count(*) AS c FROM auth GROUP BY host HAVING count(*) > 1 AND host IN $Y REQUIRE EXACT;
         q3: SELECT count(*) AS c FROM auth HAVING count(*) > 1 AND host IN $Y REQUIRE EXACT;",
    ));
    for id in ["q2", "q3"] {
        let query = intent.queries.iter().find(|q| q.query_id == id).unwrap();
        assert_eq!(query.lightcone_sql(), None, "{id}");
    }
}

/// The alternatives of one choice run on one clock and trigger: a choice
/// whose alternatives read different variables (one reads `$Y`, one reads
/// none) is refused.
#[test]
fn rejects_a_choice_whose_alternatives_read_different_variables() {
    let text = intent(
        "q1: ($Y) := SELECT host FROM flows GROUP BY host REQUIRE EXACT;
         q2: SELECT count(*) FROM auth WHERE {host IN $Y: 0.5, true: 0.5} REQUIRE EXACT;",
    );
    assert!(
        matches!(error(&text), SilError::InvalidChoice { .. }),
        "{:?}",
        parse_intents(&text)
    );
}
