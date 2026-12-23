//! A series' Prometheus labels from its OTLP attributes: the same text as the
//! receiver's OTLP ingest of raw samples. A collector view's label predicates and
//! series identity use these labels, so the collector selects and keys the
//! same series as the backend does from the raw samples. Name escaping,
//! `job` and `instance` follow the defaults of Prometheus' OTLP receiver;
//! no test compares these rules with Prometheus.
//!
//! - An attribute's value is label text by [`AttributeValue::label_text`]:
//!   a string as is, an int, double or bool printed, bytes as their list
//!   (`[1, 2]`), anything else empty.
//! - A point attribute is a label under its escaped name ([`label_name`]:
//!   `http.method` is `http_method`). Attributes whose names escape to one
//!   label are joined with `;`, in the order of their names; an empty value
//!   is no label.
//! - Resource attributes are not labels, except: `service.name` gives `job`
//!   (`<service.namespace>/<service.name>` when the namespace is set) and
//!   `service.instance.id` gives `instance`, over any point attribute of
//!   that name; and each resource attribute named in
//!   `promote_resource_attributes` is a label where no point attribute gave
//!   it. An empty value is no label. A list of names to promote is read by
//!   [`promoted_resource_attributes`].
//!
//! [`GOLDEN_OTLP_PROMETHEUS_LABELS`] pins these rules.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

/// The golden table of these rules (`tests/golden/otlp-prometheus-labels.json`):
/// cases of resource and point attributes with their expected labels,
/// sorted by name, without `__name__`.
pub const GOLDEN_OTLP_PROMETHEUS_LABELS: &str =
    include_str!("../tests/golden/otlp-prometheus-labels.json");

/// An OTLP attribute's value (`AnyValue`), as far as its label text needs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AttributeValue<'a> {
    String(&'a str),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(&'a [u8]),
    /// An array, a key-value list, or no value.
    Other,
}

impl<'a> AttributeValue<'a> {
    /// The value as label text, which every reader of an OTLP attribute as
    /// a label uses: a string as is; a bool `true` or `false`; an int in
    /// decimal (`-7`); a double as Rust's `f64` `Display` (`1.5`, `2` for
    /// 2.0, `NaN`, `inf`, `-inf`); bytes as their decimal list (`[1, 2]`,
    /// `[]`); anything else empty text. Empty text is no label, but still
    /// one part of a `;`-joined label. A double never prints with an
    /// exponent: `1e21` is `1000000000000000000000`, `-0.0` is `-0`.
    pub fn label_text(&self) -> Cow<'a, str> {
        match *self {
            AttributeValue::String(text) => Cow::Borrowed(text),
            AttributeValue::Bool(true) => Cow::Borrowed("true"),
            AttributeValue::Bool(false) => Cow::Borrowed("false"),
            AttributeValue::Int(integer) => Cow::Owned(integer.to_string()),
            AttributeValue::Double(double) => Cow::Owned(double.to_string()),
            AttributeValue::Bytes(bytes) => Cow::Owned(format!("{bytes:?}")),
            AttributeValue::Other => Cow::Borrowed(""),
        }
    }
}

/// The labels a Resource gives each of its series: `job`, `instance` and
/// the promoted attributes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceLabels {
    /// From `service.name` (and `service.namespace`); never empty.
    pub job: Option<String>,
    /// From `service.instance.id`; never empty.
    pub instance: Option<String>,
    /// The promoted resource attributes, by label name; no empty values.
    pub promoted: BTreeMap<String, String>,
}

impl ResourceLabels {
    /// The labels of a Resource with these `(name, value)` attributes.
    pub fn new<'a>(
        resource: impl IntoIterator<Item = (&'a str, &'a str)>,
        promote_resource_attributes: &[String],
    ) -> Self {
        let mut name = None;
        let mut namespace = None;
        let mut instance = None;
        let mut promoted = BTreeMap::new();
        for (key, value) in resource {
            match key {
                "service.name" => name = Some(value),
                "service.namespace" => namespace = Some(value),
                "service.instance.id" => instance = Some(value),
                _ => {}
            }
            if !value.is_empty() && promote_resource_attributes.iter().any(|p| p == key) {
                if let Some(label) = label_name(key) {
                    promoted.insert(label.into_owned(), value.to_string());
                }
            }
        }
        let job = name
            .map(|name| match namespace {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name.to_string(),
            })
            .filter(|job| !job.is_empty());
        let instance = instance.filter(|i| !i.is_empty()).map(str::to_string);
        Self {
            job,
            instance,
            promoted,
        }
    }

    /// The full label set (without `__name__`) of a series of this Resource
    /// with these point attributes: the point labels, then the promoted
    /// attributes where no point attribute gave the label, then `job` and
    /// `instance`. Sorted by name.
    pub fn series_labels<'a>(
        &self,
        attributes: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Vec<(String, String)> {
        let mut sorted: Vec<(&str, &str)> = attributes.into_iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        let mut labels: BTreeMap<String, String> = BTreeMap::new();
        for (key, value) in sorted {
            let Some(label) = label_name(key) else {
                continue;
            };
            match labels.entry(label.into_owned()) {
                Entry::Occupied(mut joined) => {
                    joined.get_mut().push(';');
                    joined.get_mut().push_str(value);
                }
                Entry::Vacant(_) if value.is_empty() => {}
                Entry::Vacant(entry) => {
                    entry.insert(value.to_string());
                }
            }
        }
        for (label, value) in &self.promoted {
            labels.entry(label.clone()).or_insert_with(|| value.clone());
        }
        if let Some(job) = &self.job {
            labels.insert("job".to_string(), job.clone());
        }
        if let Some(instance) = &self.instance {
            labels.insert("instance".to_string(), instance.clone());
        }
        labels.into_iter().collect()
    }
}

/// The resource attributes a list of names promotes, as a command line
/// gives them (for example `--otlp-promote-resource-attributes`): each name
/// trimmed, empty ones left out. The list written into a collector-views
/// file and every receiver's flag go through this rule, so the collector
/// and the receiver promote the same attributes.
pub fn promoted_resource_attributes(names: &[String]) -> Vec<String> {
    names
        .iter()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
        .collect()
}

/// An OTLP attribute name as a Prometheus label name, following Prometheus' OTLP
/// receiver's default escaping (`otlptranslator.LabelNamer` with UTF-8
/// names off, `label_name_underscore_sanitization: true` and
/// `label_name_preserve_multiple_underscores: true`): each character other
/// than an ASCII letter or digit becomes `_`; then a name that starts with
/// a digit gets `key_` before it, and one that starts with a single `_`
/// gets `key`. `None` for a name Prometheus refuses: empty, or only
/// underscores once escaped.
pub fn label_name(name: &str) -> Option<Cow<'_, str>> {
    let first = *name.as_bytes().first()?;
    let valid = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let label = if name.chars().all(valid) && !first.is_ascii_digit() && !single_underscore(name) {
        Cow::Borrowed(name)
    } else {
        let escaped: String = name
            .chars()
            .map(|c| if valid(c) { c } else { '_' })
            .collect();
        if escaped.as_bytes()[0].is_ascii_digit() {
            Cow::Owned(format!("key_{escaped}"))
        } else if single_underscore(&escaped) {
            Cow::Owned(format!("key{escaped}"))
        } else {
            Cow::Owned(escaped)
        }
    };
    (!label.bytes().all(|b| b == b'_')).then_some(label)
}

fn single_underscore(name: &str) -> bool {
    name.starts_with('_') && !name.starts_with("__")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::de::IgnoredAny;

    #[derive(serde::Deserialize)]
    struct Table {
        cases: Vec<Case>,
    }

    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        #[serde(default)]
        promote_resource_attributes: Vec<String>,
        resource: Vec<(String, Value)>,
        attributes: Vec<(String, Value)>,
        labels: Vec<(String, String)>,
    }

    /// A golden attribute value: a JSON string is a string value; an object
    /// of one key is a typed one.
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Value {
        String(String),
        Typed(Typed),
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Typed {
        Bool(bool),
        Int(i64),
        /// A number, or `"NaN"`, `"inf"` or `"-inf"`.
        Double(serde_json::Value),
        Bytes(Vec<u8>),
        Array(IgnoredAny),
        Kvlist(IgnoredAny),
        Empty(IgnoredAny),
    }

    impl Value {
        fn attribute_value(&self) -> AttributeValue<'_> {
            match self {
                Value::String(text) => AttributeValue::String(text),
                Value::Typed(Typed::Bool(b)) => AttributeValue::Bool(*b),
                Value::Typed(Typed::Int(i)) => AttributeValue::Int(*i),
                Value::Typed(Typed::Double(d)) => AttributeValue::Double(match d {
                    serde_json::Value::String(text) => text.parse().unwrap(),
                    number => number.as_f64().unwrap(),
                }),
                Value::Typed(Typed::Bytes(bytes)) => AttributeValue::Bytes(bytes),
                Value::Typed(Typed::Array(_) | Typed::Kvlist(_) | Typed::Empty(_)) => {
                    AttributeValue::Other
                }
            }
        }
    }

    fn texts(pairs: &[(String, Value)]) -> Vec<(&str, Cow<'_, str>)> {
        pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.attribute_value().label_text()))
            .collect()
    }

    fn pairs<'a>(texts: &'a [(&'a str, Cow<'a, str>)]) -> impl Iterator<Item = (&'a str, &'a str)> {
        texts.iter().map(|(k, v)| (*k, v.as_ref()))
    }

    fn labels_of(case: &Case) -> Vec<(String, String)> {
        let resource = texts(&case.resource);
        let attributes = texts(&case.attributes);
        ResourceLabels::new(pairs(&resource), &case.promote_resource_attributes)
            .series_labels(pairs(&attributes))
    }

    /// A promote list is read as given, trimmed: duplicates, order and case
    /// are kept, and only empty names are dropped.
    #[test]
    fn promoted_resource_attributes_are_trimmed_without_empty_names() {
        let names = [
            " deployment.environment ",
            "",
            "  ",
            "host.name",
            "\tHost.Name\n",
            "host.name",
        ]
        .map(String::from);
        assert_eq!(
            promoted_resource_attributes(&names),
            [
                "deployment.environment",
                "host.name",
                "Host.Name",
                "host.name"
            ]
        );
    }

    /// Every case of the golden table.
    #[test]
    fn series_labels_match_the_golden_table() {
        let table: Table = serde_json::from_str(GOLDEN_OTLP_PROMETHEUS_LABELS).unwrap();
        assert!(table.cases.len() > 10);
        for case in &table.cases {
            assert_eq!(labels_of(case), case.labels, "{}", case.name);
        }
    }

    /// Every value kind's label text.
    #[test]
    fn attribute_values_label_texts() {
        let cases = [
            (AttributeValue::String("a b"), "a b"),
            (AttributeValue::Bool(true), "true"),
            (AttributeValue::Bool(false), "false"),
            (AttributeValue::Int(-7), "-7"),
            (AttributeValue::Double(1.5), "1.5"),
            (AttributeValue::Double(2.0), "2"),
            (AttributeValue::Double(1e21), "1000000000000000000000"),
            (AttributeValue::Double(f64::NAN), "NaN"),
            (AttributeValue::Double(f64::NEG_INFINITY), "-inf"),
            (AttributeValue::Bytes(&[1, 2]), "[1, 2]"),
            (AttributeValue::Bytes(&[]), "[]"),
            (AttributeValue::Other, ""),
        ];
        for (value, text) in cases {
            assert_eq!(value.label_text(), text, "{value:?}");
        }
    }

    /// Translating translated labels changes nothing, so a reader of a
    /// collector state's labels keys it as the collector did.
    #[test]
    fn translation_is_idempotent() {
        let table: Table = serde_json::from_str(GOLDEN_OTLP_PROMETHEUS_LABELS).unwrap();
        for case in &table.cases {
            let once = labels_of(case);
            assert_eq!(
                ResourceLabels::default()
                    .series_labels(once.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
                once,
                "{}",
                case.name
            );
        }
    }
}
