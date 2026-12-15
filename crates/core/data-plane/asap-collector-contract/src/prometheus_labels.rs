//! A series' Prometheus labels from its OTLP attributes, as Prometheus'
//! OTLP receiver translates them by default. A collector view's label
//! predicates and series identity use these labels, so the collector
//! selects and keys the same series as a Prometheus-compatible reader of
//! the raw samples.
//!
//! - A point attribute is a label under its escaped name ([`label_name`]:
//!   `http.method` is `http_method`). Attributes whose names escape to one
//!   label are joined with `;`, in the order of their names; an empty value
//!   is no label.
//! - Resource attributes are not labels, except: `service.name` gives `job`
//!   (`<service.namespace>/<service.name>` when the namespace is set) and
//!   `service.instance.id` gives `instance`, over any point attribute of
//!   that name; and each resource attribute named in
//!   `promote_resource_attributes` is a label where no point attribute gave
//!   it. An empty value is no label.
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

/// An OTLP attribute name as a Prometheus label name, as Prometheus' OTLP
/// receiver escapes it by default (`otlptranslator.LabelNamer` with UTF-8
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

    #[derive(serde::Deserialize)]
    struct Table {
        cases: Vec<Case>,
    }

    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        #[serde(default)]
        promote_resource_attributes: Vec<String>,
        resource: Vec<(String, String)>,
        attributes: Vec<(String, String)>,
        labels: Vec<(String, String)>,
    }

    fn pairs(pairs: &[(String, String)]) -> impl Iterator<Item = (&str, &str)> {
        pairs.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    fn labels_of(case: &Case) -> Vec<(String, String)> {
        ResourceLabels::new(pairs(&case.resource), &case.promote_resource_attributes)
            .series_labels(pairs(&case.attributes))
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

    /// Translating translated labels changes nothing, so a reader of a
    /// collector state's labels keys it as the collector did.
    #[test]
    fn translation_is_idempotent() {
        let table: Table = serde_json::from_str(GOLDEN_OTLP_PROMETHEUS_LABELS).unwrap();
        for case in &table.cases {
            let once = labels_of(case);
            assert_eq!(
                ResourceLabels::default().series_labels(pairs(&once)),
                once,
                "{}",
                case.name
            );
        }
    }
}
