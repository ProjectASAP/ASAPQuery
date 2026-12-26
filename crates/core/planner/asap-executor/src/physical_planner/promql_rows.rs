//! A bounded PromQL source row carries the entire label set, not just labels
//! mentioned by the query. The source adapter owns this lossless encoding.
use super::*;
use std::borrow::Cow;

/// Not a legal PromQL label name, so it cannot shadow a user label.
pub use planner_types::ir::schema::PROMQL_SERIES_IDENTITY as SERIES_IDENTITY_COLUMN;

/// Canonical, reversible identity. JSON object encoding preserves label names,
/// empty values and escaping; sorting makes ingestion order irrelevant. The
/// bytes are `serde_json::to_string(labels)`'s, written without serde: a
/// query encodes one identity per answer series.
pub fn encode_series_identity(labels: &BTreeMap<String, String>) -> Result<String, Error> {
    let mut out = String::with_capacity(
        2 + labels
            .iter()
            .map(|(name, value)| name.len() + value.len() + 6)
            .sum::<usize>(),
    );
    out.push('{');
    for (index, (name, value)) in labels.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        push_json_string(&mut out, name);
        out.push(':');
        push_json_string(&mut out, value);
    }
    out.push('}');
    Ok(out)
}

/// `text` as a JSON string, escaped as serde_json escapes it: `"`, `\`,
/// `\b`, `\f`, `\n`, `\r`, `\t`, other control characters as `\u00xx`
/// (lower-case hex), everything else as it is.
fn push_json_string(out: &mut String, text: &str) {
    out.push('"');
    let mut start = 0;
    for (index, byte) in text.bytes().enumerate() {
        let escape = match byte {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\x08' => "\\b",
            b'\x0c' => "\\f",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0..=0x1f => "",
            _ => continue,
        };
        out.push_str(&text[start..index]);
        if escape.is_empty() {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push_str("\\u00");
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0xf)] as char);
        } else {
            out.push_str(escape);
        }
        start = index + 1;
    }
    out.push_str(&text[start..]);
    out.push('"');
}

/// The labels of a series identity, which must be canonical: exactly the
/// text [`encode_series_identity`] writes for them (names sorted and
/// distinct, each character escaped one way). Parsed in one pass, without
/// encoding the labels again to compare.
pub fn decode_series_identity(encoded: &str) -> Result<BTreeMap<String, String>, Error> {
    let not_canonical = || invalid("series identity is not canonically encoded");
    let bytes = encoded.as_bytes();
    let mut labels = BTreeMap::new();
    if bytes.first() != Some(&b'{') {
        return Err(not_canonical());
    }
    let mut at = 1;
    let mut previous: Option<String> = None;
    if bytes.get(at) != Some(&b'}') {
        loop {
            let name = canonical_json_string(encoded, &mut at).ok_or_else(not_canonical)?;
            if bytes.get(at) != Some(&b':') {
                return Err(not_canonical());
            }
            at += 1;
            let value = canonical_json_string(encoded, &mut at).ok_or_else(not_canonical)?;
            if previous.as_ref().is_some_and(|previous| *previous >= name) {
                return Err(not_canonical());
            }
            previous = Some(name.clone());
            labels.insert(name, value);
            match bytes.get(at) {
                Some(b',') => at += 1,
                Some(b'}') => break,
                _ => return Err(not_canonical()),
            }
        }
    }
    if at + 1 != bytes.len() {
        return Err(not_canonical());
    }
    Ok(labels)
}

/// The JSON string token at `*at` of `text`, unescaped, if it is escaped
/// as [`push_json_string`] escapes; `*at` moves past it.
fn canonical_json_string(text: &str, at: &mut usize) -> Option<String> {
    let bytes = text.as_bytes();
    if bytes.get(*at) != Some(&b'"') {
        return None;
    }
    let mut out = String::new();
    let mut start = *at + 1;
    let mut index = start;
    loop {
        match *bytes.get(index)? {
            b'"' => {
                out.push_str(&text[start..index]);
                *at = index + 1;
                return Some(out);
            }
            b'\\' => {
                out.push_str(&text[start..index]);
                let (character, len) = match *bytes.get(index + 1)? {
                    b'"' => ('"', 2),
                    b'\\' => ('\\', 2),
                    b'b' => ('\x08', 2),
                    b'f' => ('\x0c', 2),
                    b'n' => ('\n', 2),
                    b'r' => ('\r', 2),
                    b't' => ('\t', 2),
                    b'u' => {
                        let hex = bytes.get(index + 2..index + 6)?;
                        let lower_hex = |b: &u8| b.is_ascii_digit() || (b'a'..=b'f').contains(b);
                        if &hex[..2] != b"00" || !hex.iter().all(lower_hex) {
                            return None;
                        }
                        let code =
                            u8::from_str_radix(std::str::from_utf8(&hex[2..]).ok()?, 16).ok()?;
                        // Only control characters without a short escape.
                        if code > 0x1f || matches!(code, 0x08 | 0x09 | 0x0a | 0x0c | 0x0d) {
                            return None;
                        }
                        (char::from(code), 6)
                    }
                    _ => return None,
                };
                out.push(character);
                index += len;
                start = index;
            }
            0..=0x1f => return None,
            _ => index += 1,
        }
    }
}

/// The series identity `identity` less the labels `excluding`, encoded as
/// [`encode_series_identity`] writes it: `{"__name__":"m","instance":"1",
/// "job":"a"}` less `instance` and `__name__` is `{"job":"a"}`
/// ([`series_identity_retain`]).
pub fn series_identity_without(identity: &str, excluding: &[String]) -> Result<String, Error> {
    series_identity_retain(
        identity,
        |name| !excluding.iter().any(|label| label == name),
        true,
    )
}

/// The series identity `identity` with only the labels whose name `keep`
/// accepts (and, unless `keep_empty_values`, whose value is not empty),
/// encoded as [`encode_series_identity`] writes it. The encoding is
/// canonical (names sorted, one way to escape each character), so this
/// copies the kept `"name":"value"` pairs' bytes in order, decoding and
/// encoding nothing; a name token with an escape is unescaped to be
/// judged. The input must be canonical, as every identity the executor
/// writes is (through [`encode_series_identity`]): only its structure is
/// checked, so input that is not a JSON object of string labels is an
/// error, as is a name with an escape [`encode_series_identity`] does not
/// write, but unsorted names (`{"b":"1","a":"2"}`) or a value escaped
/// another way (`{"a":"\/"}`) are copied as they are: checking the
/// canonical form would add a fifth to a third to the rewrite's time, on
/// every identity of every batch.
pub fn series_identity_retain(
    identity: &str,
    keep: impl Fn(&str) -> bool,
    keep_empty_values: bool,
) -> Result<String, Error> {
    let bytes = identity.as_bytes();
    let malformed = || invalid("series identity is not canonically encoded");
    let string_end = |start: usize| json_string_end(bytes, start);
    // Whether the name token `token`, quotes included, names a kept label.
    // Whether the name token from `start` to `end`, quotes included,
    // names a kept label.
    let kept = |start: usize, end: usize| -> Result<bool, Error> {
        let name = &identity[start + 1..end - 1];
        if name.contains('\\') {
            let mut probe = start;
            let name = canonical_json_string(identity, &mut probe).ok_or_else(malformed)?;
            Ok(keep(&name))
        } else {
            Ok(keep(name))
        }
    };
    if bytes.first() != Some(&b'{') {
        return Err(malformed());
    }
    let mut out = String::with_capacity(identity.len());
    out.push('{');
    let mut i = 1;
    if bytes.get(i) == Some(&b'"') {
        loop {
            let name_end = string_end(i).ok_or_else(malformed)?;
            if bytes.get(name_end) != Some(&b':') {
                return Err(malformed());
            }
            let value_end = string_end(name_end + 1).ok_or_else(malformed)?;
            let empty_value = value_end == name_end + 3;
            if (keep_empty_values || !empty_value) && kept(i, name_end)? {
                if out.len() > 1 {
                    out.push(',');
                }
                out.push_str(&identity[i..value_end]);
            }
            i = value_end;
            if bytes.get(i) != Some(&b',') {
                break;
            }
            i += 1;
        }
    }
    if bytes.get(i) != Some(&b'}') || i + 1 != bytes.len() {
        return Err(malformed());
    }
    out.push('}');
    Ok(out)
}

/// The index after the JSON string token that starts at `start` of
/// `bytes`, escapes skipped unchecked.
fn json_string_end(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'"') {
        return None;
    }
    let mut i = start + 1;
    while let Some(&byte) = bytes.get(i) {
        match byte {
            b'\\' => i += 2,
            b'"' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// One label of a series identity, name and value unescaped.
pub type LabelPair<'a> = (Cow<'a, str>, Cow<'a, str>);

/// The labels of the canonical series identity `identity`
/// ([`encode_series_identity`]) in its order, each name and value
/// unescaped, borrowed from `identity` when it has no escape: one scan for
/// every label.
pub fn series_identity_pairs(identity: &str) -> Result<Vec<LabelPair<'_>>, Error> {
    let not_canonical = || invalid("series identity is not canonically encoded");
    let bytes = identity.as_bytes();
    // The JSON string token from `at`, unescaped; `at` moves past it.
    let token = |at: &mut usize| -> Result<Cow<'_, str>, Error> {
        let end = json_string_end(bytes, *at).ok_or_else(not_canonical)?;
        let text = &identity[*at + 1..end - 1];
        if text.contains('\\') {
            return canonical_json_string(identity, at)
                .map(Cow::Owned)
                .ok_or_else(not_canonical);
        }
        *at = end;
        Ok(Cow::Borrowed(text))
    };
    if bytes.first() != Some(&b'{') {
        return Err(not_canonical());
    }
    let mut pairs = Vec::new();
    let mut at = 1;
    if bytes.get(at) == Some(&b'}') && at + 1 == bytes.len() {
        return Ok(pairs);
    }
    loop {
        let name = token(&mut at)?;
        if bytes.get(at) != Some(&b':') {
            return Err(not_canonical());
        }
        at += 1;
        pairs.push((name, token(&mut at)?));
        match bytes.get(at) {
            Some(b',') => at += 1,
            Some(b'}') if at + 1 == bytes.len() => return Ok(pairs),
            _ => return Err(not_canonical()),
        }
    }
}

/// Construct source rows only from full identities. The named label columns
/// are projections of that same identity and cannot independently redefine it.
/// A fixture for the Planner's own tests (`test-support`).
#[cfg(any(test, feature = "test-support"))]
pub fn series_row(
    schema: &SchemaRef,
    labels: &BTreeMap<String, String>,
    timestamp: i64,
    value: f64,
) -> Result<Vec<crate::values::Value>, Error> {
    use crate::values::Value;
    use planner_types::ir::schema::FieldDataType as SummaryFamilyType;
    let identity = encode_series_identity(labels)?;
    let mut found = false;
    let row = schema
        .fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if field.name == SERIES_IDENTITY_COLUMN {
                if field.dtype != SummaryFamilyType::Plain(DataType::Utf8)
                    || field.nullable
                    || found
                {
                    return Err(invalid("invalid series identity column"));
                }
                found = true;
                Ok(Value::Utf8(identity.clone().into()))
            } else if Some(index) == schema.time_index {
                Ok(Value::Timestamp(timestamp))
            } else if field.name == "value"
                && field.dtype == SummaryFamilyType::Plain(DataType::Float64)
            {
                Ok(Value::Float64(value))
            } else if field.dtype == SummaryFamilyType::Plain(DataType::Utf8) {
                Ok(labels.get(&field.name).map_or_else(
                    || Value::Utf8("".into()),
                    |value| Value::Utf8(value.clone().into()),
                ))
            } else {
                Err(invalid("unsupported PromQL source column"))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !found {
        return Err(invalid("source lacks its full series identity"));
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The identity less `excluding` by decoding, filtering and encoding
    /// again: the reference [`series_identity_without`] must equal byte for
    /// byte.
    fn decoded_without(identity: &str, excluding: &[String]) -> String {
        let mut labels = decode_series_identity(identity).unwrap();
        labels.retain(|name, _| !excluding.contains(name));
        encode_series_identity(&labels).unwrap()
    }

    /// Over label sets with escaped quotes, backslashes, control
    /// characters, unicode and empty values, excluding none, some or every
    /// label (and labels that are absent), the streaming rewrite equals the
    /// decoded one byte for byte.
    #[test]
    fn series_identity_without_equals_decode_filter_encode() {
        let texts = [
            "",
            "a",
            "job",
            "q\"uote",
            "back\\slash",
            "\\\"",
            "tab\tnew\nline\u{1}",
            "ünïcødé ☃ 𝄞",
            "\"",
            "\\",
            "comma,colon:brace}{",
            "__name__",
        ];
        let mut identities = Vec::new();
        for (i, first) in texts.iter().enumerate() {
            for (j, second) in texts.iter().enumerate() {
                let mut labels = BTreeMap::new();
                labels.insert((*first).to_string(), (*second).to_string());
                labels.insert((*second).to_string(), format!("{first}{i}"));
                labels.insert(format!("{second}{j}"), String::new());
                labels.insert("__name__".to_string(), "m".to_string());
                identities.push(encode_series_identity(&labels).unwrap());
            }
        }
        identities.push(encode_series_identity(&BTreeMap::new()).unwrap());
        let mut exclusions: Vec<Vec<String>> = vec![vec![], vec!["absent".into()]];
        exclusions.extend(texts.iter().map(|text| vec![(*text).to_string()]));
        exclusions.push(texts.iter().map(|text| (*text).to_string()).collect());
        for identity in &identities {
            let every: Vec<String> = decode_series_identity(identity)
                .unwrap()
                .into_keys()
                .collect();
            for excluding in exclusions.iter().chain([&every]) {
                assert_eq!(
                    series_identity_without(identity, excluding).unwrap(),
                    decoded_without(identity, excluding),
                    "{identity} less {excluding:?}"
                );
            }
            // Kept by a predicate, empty values dropped: as decoding,
            // filtering and encoding.
            for excluding in &exclusions {
                let mut labels = decode_series_identity(identity).unwrap();
                labels.retain(|name, value| !value.is_empty() && !excluding.contains(name));
                assert_eq!(
                    series_identity_retain(
                        identity,
                        |name| !excluding.iter().any(|x| x == name),
                        false
                    )
                    .unwrap(),
                    encode_series_identity(&labels).unwrap(),
                    "{identity} less {excluding:?} and empty values"
                );
            }
            assert_eq!(series_identity_without(identity, &every).unwrap(), "{}");
            assert_eq!(series_identity_without(identity, &[]).unwrap(), *identity);
            // Every label in one scan, as decoding reads them.
            let pairs: Vec<(String, String)> = series_identity_pairs(identity)
                .unwrap()
                .into_iter()
                .map(|(name, value)| (name.into_owned(), value.into_owned()))
                .collect();
            let decoded: Vec<(String, String)> = decode_series_identity(identity)
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(pairs, decoded, "{identity}");
        }
        for malformed in ["", "{", "{\"a\"}", "{\"a\":\"b\"", "{\"a\":\"b\"}x", "[]"] {
            assert!(series_identity_pairs(malformed).is_err(), "{malformed}");
        }
    }

    /// The labels of `encoded` as serde_json reads them, accepted only when
    /// serde_json writes them back as exactly `encoded`: the canonical
    /// form [`decode_series_identity`] must accept, and nothing else.
    fn serde_decoded(encoded: &str) -> Option<BTreeMap<String, String>> {
        let labels: BTreeMap<String, String> = serde_json::from_str(encoded).ok()?;
        (serde_json::to_string(&labels).ok()? == encoded).then_some(labels)
    }

    /// Over label sets with every control character, quotes, backslashes,
    /// DEL, unicode and empty values, the identity is serde_json's text,
    /// and it decodes back to its labels.
    #[test]
    fn encode_writes_serde_json_text_and_decode_reads_it_back() {
        let mut texts: Vec<String> = (0u8..0x20).map(|b| format!("a{}b", b as char)).collect();
        texts.extend(
            [
                "",
                "\"",
                "\\",
                "\u{7f}",
                "ünïcødé ☃ 𝄞",
                "/",
                "\\u0041",
                "__name__",
            ]
            .map(String::from),
        );
        for (i, name) in texts.iter().enumerate() {
            let labels: BTreeMap<String, String> = [
                (name.clone(), texts[(i + 1) % texts.len()].clone()),
                (format!("{name}{i}"), String::new()),
                ("job".to_string(), name.clone()),
            ]
            .into_iter()
            .collect();
            let encoded = encode_series_identity(&labels).unwrap();
            assert_eq!(encoded, serde_json::to_string(&labels).unwrap());
            assert_eq!(decode_series_identity(&encoded).unwrap(), labels);
        }
        assert_eq!(encode_series_identity(&BTreeMap::new()).unwrap(), "{}");
        assert_eq!(decode_series_identity("{}").unwrap(), BTreeMap::new());
    }

    /// Over identities mutated a character at a time, decode accepts
    /// exactly the texts serde_json reads and writes back unchanged, with
    /// the same labels.
    #[test]
    fn decode_accepts_exactly_the_canonical_texts() {
        const ALPHABET: [char; 21] = [
            '"', '\\', 'u', '0', '1', 'a', 'b', 'f', 'F', 'n', 't', '{', '}', ':', ',', '/',
            '\u{1}', '☃', 'A', '\u{7f}', ' ',
        ];
        let mut state = 11u64;
        let mut below = |n: usize| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize % n
        };
        let seeds = [
            r#"{}"#,
            r#"{"a":"1"}"#,
            r#"{"__name__":"m","instance":"1","job":"a"}"#,
            r#"{"\"":"\\","a\nb":"\u0001\t","z":""}"#,
            r#"{"a":"\b\f\r","b":"☃\u001f"}"#,
        ];
        let (mut accepted, mut refused) = (0, 0);
        for case in 0..50_000 {
            let mut identity: Vec<char> = seeds[case % seeds.len()].chars().collect();
            for _ in 0..1 + below(3) {
                let at = below(identity.len() + 1);
                let letter = ALPHABET[below(ALPHABET.len())];
                match below(4) {
                    0 if at < identity.len() => identity[at] = letter,
                    1 => identity.insert(at, letter),
                    2 if at < identity.len() => drop(identity.remove(at)),
                    _ if at + 1 < identity.len() => identity.swap(at, at + 1),
                    _ => {}
                }
            }
            let identity: String = identity.into_iter().collect();
            let decoded = decode_series_identity(&identity).ok();
            assert_eq!(decoded, serde_decoded(&identity), "{identity}");
            match decoded {
                Some(_) => accepted += 1,
                None => refused += 1,
            }
        }
        assert!(accepted > 2_000 && refused > 2_000, "{accepted}/{refused}");
    }

    /// Input that is not a JSON object of string labels is an error.
    #[test]
    fn series_identity_without_refuses_a_malformed_identity() {
        for identity in [
            "",
            "{",
            "}",
            "[]",
            r#"{"a"}"#,
            r#"{"a":1}"#,
            r#"{"a":"b",}"#,
            r#"{"a":"b""c":"d"}"#,
            r#"{"a":"b"} "#,
            r#"{"a":"b"#,
            r#"{"a\":"b"}"#,
        ] {
            assert!(
                series_identity_without(identity, &["x".into()]).is_err(),
                "{identity}"
            );
        }
    }

    /// Over identities mutated a character at a time (replaced, inserted,
    /// removed, or two swapped), the rewrite never panics, and equals
    /// decode, filter, encode wherever [`decode_series_identity`] accepts
    /// the input. Input decode refuses may be copied (see
    /// [`series_identity_without`]).
    #[test]
    fn series_identity_without_equals_decode_on_mutated_identities() {
        const ALPHABET: [char; 18] = [
            '"', '\\', 'u', '0', '1', 'a', 'b', 'f', 'F', 'n', 't', '{', '}', ':', ',', '/',
            '\u{1}', '☃',
        ];
        let mut state = 7u64;
        let mut below = |n: usize| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize % n
        };
        let seeds = [
            r#"{}"#,
            r#"{"a":"1"}"#,
            r#"{"__name__":"m","instance":"1","job":"a"}"#,
            r#"{"\"":"\\","a\nb":"\u0001\t","z":""}"#,
            r#"{"a":"\b\f\r","b":"☃\u001f"}"#,
        ];
        let exclusions: [Vec<String>; 3] = [
            vec![],
            vec!["a".into()],
            vec!["instance".into(), "\"".into()],
        ];
        let (mut accepted, mut refused) = (0, 0);
        for case in 0..20_000 {
            let mut identity: Vec<char> = seeds[case % seeds.len()].chars().collect();
            for _ in 0..1 + below(3) {
                let at = below(identity.len() + 1);
                let letter = ALPHABET[below(ALPHABET.len())];
                match below(4) {
                    0 if at < identity.len() => identity[at] = letter,
                    1 => identity.insert(at, letter),
                    2 if at < identity.len() => drop(identity.remove(at)),
                    _ if at + 1 < identity.len() => identity.swap(at, at + 1),
                    _ => {}
                }
            }
            let identity: String = identity.into_iter().collect();
            let excluding = &exclusions[case % exclusions.len()];
            let rewritten = series_identity_without(&identity, excluding);
            match decode_series_identity(&identity) {
                Ok(_) => {
                    accepted += 1;
                    assert_eq!(
                        rewritten.unwrap(),
                        decoded_without(&identity, excluding),
                        "{identity}"
                    );
                }
                Err(_) => refused += 1,
            }
        }
        assert!(accepted > 1_000 && refused > 1_000, "{accepted}/{refused}");
    }
}
