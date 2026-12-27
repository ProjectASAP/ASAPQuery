//! What a source that computes plan nodes before ingest (such as a
//! collector) declares it can run ([`SourceCapabilities`]): the input of the
//! planner's source phase, which decides which nodes of a selected plan the
//! source computes. The JSON is what such a source prints (for the
//! collector, `asap-collector --print-capabilities`), version
//! [`SOURCE_CAPABILITIES_VERSION`].

use std::collections::BTreeMap;

use crate::deployment_capabilities::{DeploymentCapabilities, SupportedSummary};
use crate::ir::operator::arguments::Source;
use crate::ir::operator::{OperatorKind, Reduction};
use crate::ir::scalar::CompareOpKind;
use crate::summary_type::ExactKind;
use serde::{Deserialize, Serialize, Serializer};

/// The version of this format; a reader refuses one it does not know.
pub const SOURCE_CAPABILITIES_VERSION: u32 = 3;

/// What a source that computes plan nodes before ingest declares it can
/// run: the source phase's input.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceCapabilities {
    /// [`SOURCE_CAPABILITIES_VERSION`].
    pub capabilities_version: u32,
    /// The planner's executor capabilities, with the source's sketch
    /// entries. The source phase places views by `supported_summaries`
    /// only; it does not read the other fields, such as
    /// `excluded_candidates`.
    pub executor: SourceExecutorCapabilities,
    /// Comparisons of a label column with a `Utf8` literal, for every
    /// operator that takes a predicate.
    pub predicate_ops: Vec<CompareOpKind>,
    /// The exact accumulators a source view builds, by `ExactKind`'s
    /// serde names: the source phase places an exact accumulator view on the
    /// source, and the source loads one, only if
    /// `exact_accumulators.contains(&kind)`. Absent: none.
    #[serde(default)]
    pub exact_accumulators: Vec<ExactKind>,
    /// The operators the source runs.
    pub operators: Vec<OperatorCapability>,
    /// How series are partitioned across source instances.
    pub placement: Placement,
    /// The longest time after a window's end before it is emitted.
    pub window_close_delay_ms: u64,
}

impl SourceCapabilities {
    /// Reads the capabilities JSON and refuses what no source
    /// states: another `capabilities_version`, `sources` on an operator
    /// other than `Scan`, `reductions` on an operator other than a summary
    /// build, and an operator listed twice.
    pub fn from_json(text: &str) -> Result<Self, SourceCapabilitiesError> {
        // The version first: a file of another version may not parse as this one.
        #[derive(Deserialize)]
        struct Version {
            capabilities_version: u32,
        }
        let Version {
            capabilities_version,
        } = serde_json::from_str(text).map_err(SourceCapabilitiesError::Parse)?;
        if capabilities_version != SOURCE_CAPABILITIES_VERSION {
            return Err(SourceCapabilitiesError::Version(capabilities_version));
        }
        let capabilities: Self =
            serde_json::from_str(text).map_err(SourceCapabilitiesError::Parse)?;
        for (at, operator) in capabilities.operators.iter().enumerate() {
            let kind = operator.kind;
            if !operator.sources.is_empty() && kind != OperatorKind::Scan {
                return Err(SourceCapabilitiesError::Operators(format!(
                    "sources on {kind:?}"
                )));
            }
            let builds_summary = matches!(
                kind,
                OperatorKind::SummaryTumblingWindowChain | OperatorKind::SummaryAgg
            );
            if !operator.reductions.is_empty() && !builds_summary {
                return Err(SourceCapabilitiesError::Operators(format!(
                    "reductions on {kind:?}"
                )));
            }
            if capabilities.operators[..at].iter().any(|o| o.kind == kind) {
                return Err(SourceCapabilitiesError::Operators(format!(
                    "{kind:?} listed twice"
                )));
            }
        }
        Ok(capabilities)
    }

    /// The entry of operator `kind`, or `None` when the source does not
    /// run it.
    pub fn operator(&self, kind: OperatorKind) -> Option<&OperatorCapability> {
        self.operators.iter().find(|operator| operator.kind == kind)
    }
}

/// Why [`SourceCapabilities::from_json`] refuses a text. Every variant
/// is bad input.
#[derive(Debug)]
pub enum SourceCapabilitiesError {
    /// The text's `capabilities_version`, which is not [`SOURCE_CAPABILITIES_VERSION`].
    Version(u32),
    /// The text is not capabilities JSON of this version.
    Parse(serde_json::Error),
    /// An operator entry no source states, e.g. `sources on Filter`.
    Operators(String),
}

impl std::fmt::Display for SourceCapabilitiesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Version(version) => write!(
                f,
                "capabilities_version {version} is not {SOURCE_CAPABILITIES_VERSION}"
            ),
            Self::Parse(error) => write!(f, "{error}"),
            Self::Operators(reason) => write!(f, "operators: {reason}"),
        }
    }
}

impl std::error::Error for SourceCapabilitiesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Parse(error) => Some(error),
            Self::Version(_) | Self::Operators(_) => None,
        }
    }
}

/// `executor`: `DeploymentCapabilities` with its planner serde, except that
/// `supported_summaries` holds [`SourceSummary`] entries. JSON:
/// `supported_summaries` first, then `rest`'s other fields as the planner
/// serializes them.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceExecutorCapabilities {
    /// One entry per sketch the source builds.
    pub supported_summaries: Vec<SourceSummary>,
    /// Every other field; its own `supported_summaries` is `None`.
    pub rest: DeploymentCapabilities,
}

impl Serialize for SourceExecutorCapabilities {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};
        let serde_json::Value::Object(rest) =
            serde_json::to_value(&self.rest).map_err(S::Error::custom)?
        else {
            return Err(S::Error::custom("DeploymentCapabilities is not an object"));
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("supported_summaries", &self.supported_summaries)?;
        for (key, value) in rest.iter().filter(|(k, _)| *k != "supported_summaries") {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

/// By hand, not `#[serde(flatten)]`: `DeploymentCapabilities` denies
/// unknown fields, which a flattened struct cannot.
impl<'de> Deserialize<'de> for SourceExecutorCapabilities {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let mut fields = serde_json::Map::deserialize(deserializer)?;
        let summaries = fields
            .remove("supported_summaries")
            .ok_or_else(|| D::Error::missing_field("supported_summaries"))?;
        Ok(Self {
            supported_summaries: serde_json::from_value(summaries).map_err(D::Error::custom)?,
            rest: serde_json::from_value(serde_json::Value::Object(fields))
                .map_err(D::Error::custom)?,
        })
    }
}

/// An entry of `executor.supported_summaries`: the planner's
/// `SupportedSummary` plus what only the source states.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSummary {
    /// The sketch and the readouts the source answers from it.
    pub summary: SupportedSummary,
    /// What the sketch reads from a sample.
    pub input: SummaryInputKind,
    /// Each size parameter, by its `SketchParams` field name, with the
    /// values the source accepts.
    pub parameters: BTreeMap<String, ParameterRange>,
}

/// What a summary reads from a sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SummaryInputKind {
    /// The sample value: `{"item": null, "weight": {"Column": "SampleValue"}}`.
    Value,
    /// One label's value, as the item.
    Label,
}

/// The bounds a parameter must meet; `None` leaves that side open. JSON:
/// the bounds that are set, whole ones as integers, e.g. `{"gt": 0, "lt": 1}`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterRange {
    /// Exclusive lower bound.
    pub gt: Option<f64>,
    /// Inclusive lower bound.
    pub ge: Option<f64>,
    /// Exclusive upper bound.
    pub lt: Option<f64>,
    /// Inclusive upper bound.
    pub le: Option<f64>,
}

impl ParameterRange {
    /// Whether `v` meets every bound; NaN meets none.
    pub fn contains(&self, v: f64) -> bool {
        self.gt.is_none_or(|b| v > b)
            && self.ge.is_none_or(|b| v >= b)
            && self.lt.is_none_or(|b| v < b)
            && self.le.is_none_or(|b| v <= b)
    }
}

impl Serialize for ParameterRange {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let bounds = [
            ("gt", self.gt),
            ("ge", self.ge),
            ("lt", self.lt),
            ("le", self.le),
        ];
        let mut map = serializer.serialize_map(None)?;
        for (name, bound) in bounds {
            match bound {
                // Whole bounds print as integers (`1`, not `1.0`).
                Some(b) if b.fract() == 0.0 && b.abs() < 2f64.powi(53) => {
                    map.serialize_entry(name, &(b as i64))?
                }
                Some(b) => map.serialize_entry(name, &b)?,
                None => {}
            }
        }
        map.end()
    }
}

/// One operator the source runs, with the limits of that operator only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorCapability {
    /// The planner's name of the operator.
    pub kind: OperatorKind,
    /// `Scan`: the `Source` variants it reads, e.g. `TimeSeries`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<ScanSourceKind>,
    /// A summary build: the `Reduction` variants it runs, e.g. `PerEntity`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reductions: Vec<ReductionKind>,
}

/// A planner `Source` variant without its arguments, by the variant's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ScanSourceKind {
    /// `Source::TimeSeries`.
    TimeSeries,
    /// `Source::Table`.
    Table,
}

impl ScanSourceKind {
    /// The kind of `source`, e.g. `TimeSeries` for `Source::TimeSeries { .. }`.
    pub fn of(source: &Source) -> Self {
        match source {
            Source::TimeSeries { .. } => Self::TimeSeries,
            Source::Table { .. } => Self::Table,
        }
    }
}

/// A planner `Reduction` variant without its arguments, by the variant's
/// name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReductionKind {
    /// `Reduction::PerEntity`: one state per series.
    PerEntity,
    /// `Reduction::Reduce`: one state per group of its group keys.
    Reduce,
}

impl ReductionKind {
    /// The kind of `reduction`, e.g. `PerEntity` for `Reduction::PerEntity`.
    pub fn of<C>(reduction: &Reduction<C>) -> Self {
        match reduction {
            Reduction::PerEntity => Self::PerEntity,
            Reduction::Reduce(_) => Self::Reduce,
        }
    }
}

/// How series are partitioned across source instances.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    /// What all samples reaching one instance share.
    pub partitioned_by: PartitionedBy,
}

/// What all samples reaching one source instance share.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionedBy {
    /// `"series"`: all samples of one series reach one instance.
    Series,
    /// `{"labels": [..]}`: all series with equal values of these labels do.
    Labels(Vec<String>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deployment_capabilities::CounterSemanticsSupport;
    use crate::summary_type::SketchAlgorithm;

    fn example() -> SourceCapabilities {
        SourceCapabilities {
            capabilities_version: SOURCE_CAPABILITIES_VERSION,
            executor: SourceExecutorCapabilities {
                supported_summaries: vec![SourceSummary {
                    summary: SupportedSummary {
                        summary_type: SketchAlgorithm::DDSketch,
                        readouts: Vec::new(),
                    },
                    input: SummaryInputKind::Value,
                    parameters: BTreeMap::from([(
                        "alpha".to_string(),
                        ParameterRange {
                            gt: Some(0.0),
                            lt: Some(1.0),
                            ..Default::default()
                        },
                    )]),
                }],
                rest: DeploymentCapabilities {
                    supported_summaries: None,
                    counter_semantics: CounterSemanticsSupport {
                        reset_handling: false,
                        extrapolation: false,
                    },
                    ..Default::default()
                },
            },
            predicate_ops: vec![CompareOpKind::Eq, CompareOpKind::Ne],
            exact_accumulators: vec![ExactKind::Sum],
            operators: vec![OperatorCapability {
                kind: OperatorKind::Scan,
                sources: vec![ScanSourceKind::TimeSeries],
                reductions: Vec::new(),
            }],
            placement: Placement {
                partitioned_by: PartitionedBy::Series,
            },
            window_close_delay_ms: 6000,
        }
    }

    /// The printed JSON reads back into the same value, and `executor`
    /// prints `supported_summaries` first and whole bounds as integers.
    #[test]
    fn capabilities_round_trip_through_json() {
        let capabilities = example();
        let json = serde_json::to_string(&capabilities).unwrap();
        assert!(
            json.contains(r#""executor":{"supported_summaries":[{"#),
            "{json}"
        );
        assert!(json.contains(r#""alpha":{"gt":0,"lt":1}"#), "{json}");
        let read: SourceCapabilities = serde_json::from_str(&json).unwrap();
        assert_eq!(read, capabilities);
    }

    /// A file without `exact_accumulators` places no exact accumulator;
    /// an unknown field is refused, in `executor` too.
    #[test]
    fn missing_exact_accumulators_is_none_and_unknown_fields_are_refused() {
        let mut json = serde_json::to_value(example()).unwrap();
        json.as_object_mut().unwrap().remove("exact_accumulators");
        let read: SourceCapabilities = serde_json::from_value(json.clone()).unwrap();
        assert!(read.exact_accumulators.is_empty());
        let mut unknown = json.clone();
        unknown["surprise"] = 1.into();
        assert!(serde_json::from_value::<SourceCapabilities>(unknown).is_err());
        json["executor"]["surprise"] = 1.into();
        assert!(serde_json::from_value::<SourceCapabilities>(json).is_err());
    }

    /// `from_json` reads the printed JSON back, and finds each listed
    /// operator by its kind.
    #[test]
    fn from_json_reads_the_printed_json() {
        let json = serde_json::to_string(&example()).unwrap();
        let read = SourceCapabilities::from_json(&json).unwrap();
        assert_eq!(read, example());
        let scan = read.operator(OperatorKind::Scan).unwrap();
        assert_eq!(scan.sources, [ScanSourceKind::TimeSeries]);
        assert!(read.operator(OperatorKind::Join).is_none());
    }

    /// `from_json` on `example()` with `edit` applied: the refusal's text.
    fn refusal(edit: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut json = serde_json::to_value(example()).unwrap();
        edit(&mut json);
        SourceCapabilities::from_json(&json.to_string())
            .unwrap_err()
            .to_string()
    }

    /// Another `capabilities_version` is refused, naming both versions.
    #[test]
    fn another_version_is_refused() {
        let text = refusal(|json| json["capabilities_version"] = 2.into());
        assert_eq!(text, "capabilities_version 2 is not 3");
    }

    /// A text that is not capabilities JSON is refused with serde's error.
    #[test]
    fn a_text_that_is_not_capabilities_json_is_refused() {
        let error = SourceCapabilities::from_json("{}").unwrap_err();
        assert!(
            matches!(error, SourceCapabilitiesError::Parse(_)),
            "{error}"
        );
        assert!(
            error.to_string().contains("capabilities_version"),
            "{error}"
        );
    }

    /// A source or reduction name the planner does not have is refused.
    #[test]
    fn unknown_source_and_reduction_names_are_refused() {
        let text = refusal(|json| json["operators"][0]["sources"] = serde_json::json!(["Logs"]));
        assert!(text.contains("unknown variant `Logs`"), "{text}");
        let text = refusal(|json| {
            json["operators"][0]["kind"] = "SummaryAgg".into();
            json["operators"][0]["sources"] = serde_json::json!([]);
            json["operators"][0]["reductions"] = serde_json::json!(["PerSeries"]);
        });
        assert!(text.contains("unknown variant `PerSeries`"), "{text}");
    }

    /// `sources` on an operator other than `Scan` is refused.
    #[test]
    fn sources_off_a_scan_are_refused() {
        let text = refusal(|json| json["operators"][0]["kind"] = "Filter".into());
        assert_eq!(text, "operators: sources on Filter");
    }

    /// `reductions` on an operator that builds no summary is refused.
    #[test]
    fn reductions_off_a_summary_build_are_refused() {
        let text = refusal(|json| {
            json["operators"][0]["reductions"] = serde_json::json!(["PerEntity"]);
        });
        assert_eq!(text, "operators: reductions on Scan");
    }

    /// An operator listed twice is refused.
    #[test]
    fn an_operator_listed_twice_is_refused() {
        let text = refusal(|json| {
            let scan = json["operators"][0].clone();
            json["operators"].as_array_mut().unwrap().push(scan);
        });
        assert_eq!(text, "operators: Scan listed twice");
    }

    /// The kinds print as the planner's variant names.
    #[test]
    fn kinds_are_the_planner_variant_names() {
        let source = Source::Table {
            table_ref: "t".into(),
        };
        assert_eq!(ScanSourceKind::of(&source), ScanSourceKind::Table);
        let reduction: Reduction = Reduction::PerEntity;
        assert_eq!(ReductionKind::of(&reduction), ReductionKind::PerEntity);
        assert_eq!(
            serde_json::to_string(&[ReductionKind::PerEntity, ReductionKind::Reduce]).unwrap(),
            r#"["PerEntity","Reduce"]"#
        );
        assert_eq!(
            serde_json::to_string(&[ScanSourceKind::TimeSeries, ScanSourceKind::Table]).unwrap(),
            r#"["TimeSeries","Table"]"#
        );
    }
}
