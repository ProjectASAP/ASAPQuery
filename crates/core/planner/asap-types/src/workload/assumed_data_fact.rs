//! A data fact the data workload does not declare, which the planner
//! replaced by a written default: what it assumed, for which sources, and
//! whether a plan's accuracy target depends on the assumption. The plan
//! output names each one as a warning, so a deployment knows which facts to
//! declare.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::ValueMagnitudeRange;

/// One assumption a plan rests on. E.g. a DDSketch over `latency`'s
/// `value`, whose source declares no `column_magnitudes`, is costed for
/// magnitudes in [1, 1e9]:
/// `AssumedDataFact { sources: ["latency"], assumption:
/// DDSketchValueMagnitudeRange { column: "value", assumed_range: [1, 1e9] } }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssumedDataFact {
    /// The sources (PromQL metrics or SQL tables) the assumption is about,
    /// those that do not declare the fact, in name order; empty when the
    /// state reads no source (the warning then names the data workload).
    pub sources: Vec<String>,
    /// What was assumed in place of the undeclared fact.
    pub assumption: DataFactAssumption,
}

/// The default value the planner used for one undeclared fact. JSON: the
/// snake_case variant name, e.g. `{"ddsketch_value_magnitude_range":
/// {"column": "value", "assumed_range": {"min_abs": 1.0, "max_abs": 1e9}}}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DataFactAssumption {
    /// The sources declare no `column_magnitudes` for `column`, so a
    /// DDSketch state over it is costed for magnitudes in `assumed_range`.
    /// `column` is `None` when the state folds values computed from the
    /// sources (e.g. rates), whose magnitudes no source fact declares.
    /// Cost only: the DDSketch store grows to whatever range the values
    /// span, so its relative error α holds for any range.
    #[serde(rename = "ddsketch_value_magnitude_range")]
    DDSketchValueMagnitudeRange {
        column: Option<String>,
        assumed_range: ValueMagnitudeRange,
    },
    /// The data arrival declares no `max_out_of_order_ms`, so the PromQL
    /// samples an ingestion-time `rate`, `increase` or `irate` state reads
    /// are taken to arrive in timestamp order. If one arrives late, answers
    /// may be wrong by an amount no accuracy target bounds (read in arrival
    /// order, a counter at 100 after 120 looks like a reset and adds 100
    /// to an `increase`), or ingestion may reject the sample and fail.
    InOrderArrival,
    /// The sources declare no `distinct_values_per_label` for `columns`,
    /// the key columns a semi- or anti-join with a free variable relation selects
    /// by (or the rows do not pass them on unchanged from a source), so it
    /// is costed as keeping every row of its input rather than the bound
    /// keys' share. Cost only.
    FreeVariableKeyDistinctValues { columns: Vec<String> },
    /// The sources declare no skew for `column`
    /// (`SourceFacts::zipf_exponent_per_label`), so an IN-list keeping k of
    /// its N declared values is costed as keeping k/N of the rows. A
    /// binding chosen by a top-k selects heavy values, which hold more.
    /// Cost only.
    UniformRowsPerValue { column: String },
    /// A SIL binding `$variable` holds the heaviest values of its column
    /// in `ranked_sources` (a count-ranked top-k over them), and an IN-list
    /// over these sources reads it: they are costed as these sources'
    /// heaviest values, though the top hosts of `flows` need not be the top
    /// hosts of `auth`. Cost only.
    HeaviestValuesOfAnotherSource {
        variable: String,
        ranked_sources: Vec<String>,
    },
}

impl AssumedDataFact {
    /// Whether the selected plan's answers may be wrong beyond its accuracy
    /// target when the assumption does not hold; otherwise only its cost is
    /// assumed.
    pub fn accuracy_target_depends_on_it(&self) -> bool {
        match self.assumption {
            DataFactAssumption::DDSketchValueMagnitudeRange { .. } => false,
            DataFactAssumption::InOrderArrival => true,
            DataFactAssumption::FreeVariableKeyDistinctValues { .. } => false,
            DataFactAssumption::UniformRowsPerValue { .. } => false,
            DataFactAssumption::HeaviestValuesOfAnotherSource { .. } => false,
        }
    }
}

/// The warning line, e.g. "assumed data fact: source latency declares no
/// column_magnitudes for value, so a DDSketch state over it is costed for
/// magnitudes in [1, 1000000000]; this affects cost only, the accuracy
/// guarantee does not depend on it".
impl fmt::Display for AssumedDataFact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sources = match self.sources.as_slice() {
            [] => "the data workload".to_string(),
            [one] => format!("source {one}"),
            many => format!("sources {}", many.join(", ")),
        };
        write!(f, "assumed data fact: ")?;
        match &self.assumption {
            DataFactAssumption::DDSketchValueMagnitudeRange {
                column,
                assumed_range,
            } => {
                match column {
                    Some(column) => write!(
                        f,
                        "{sources} declares no column_magnitudes for {column}, so a DDSketch \
                         state over it"
                    )?,
                    None => write!(
                        f,
                        "a DDSketch state folds values computed from {sources}, whose \
                         magnitudes no source declares, so it"
                    )?,
                }
                write!(
                    f,
                    " is costed for magnitudes in [{}, {}]",
                    assumed_range.min_abs, assumed_range.max_abs
                )?
            }
            DataFactAssumption::InOrderArrival => write!(
                f,
                "the data arrival declares no max_out_of_order_ms, so the samples of {sources} \
                 that an ingestion-time rate, increase or irate state reads are taken to arrive \
                 in timestamp order"
            )?,
            DataFactAssumption::FreeVariableKeyDistinctValues { columns } => write!(
                f,
                "{sources} declares no distinct_values_per_label for {}, so a semi-join with a \
                 free variable relation on it is costed as keeping every row",
                columns.join(", ")
            )?,
            DataFactAssumption::UniformRowsPerValue { column } => write!(
                f,
                "{sources} declares no zipf_exponent_per_label for {column}, so an IN-list \
                 keeping k of its N values is costed as keeping k/N of the rows"
            )?,
            DataFactAssumption::HeaviestValuesOfAnotherSource {
                variable,
                ranked_sources,
            } => write!(
                f,
                "{sources} reads ${variable}, the heaviest values of {}, which are costed as \
                 its own heaviest values",
                ranked_sources.join(", ")
            )?,
        }
        if self.accuracy_target_depends_on_it() {
            write!(
                f,
                "; if this does not hold, answers may be wrong by an amount no accuracy target \
                 bounds (a late sample can be read as a counter reset), or ingestion may fail"
            )
        } else {
            write!(
                f,
                "; this affects cost only, the accuracy guarantee does not depend on it"
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One source is named alone, several in a list, none as the data
    /// workload; an accuracy-affecting assumption says answers may be wrong
    /// beyond any accuracy target.
    #[test]
    fn the_warning_names_the_sources_the_default_and_the_accuracy_effect() {
        let ddsketch = AssumedDataFact {
            sources: vec!["latency".into()],
            assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
                column: Some("value".into()),
                assumed_range: ValueMagnitudeRange {
                    min_abs: 1.0,
                    max_abs: 1e9,
                },
            },
        };
        assert_eq!(
            ddsketch.to_string(),
            "assumed data fact: source latency declares no column_magnitudes for value, so a \
             DDSketch state over it is costed for magnitudes in [1, 1000000000]; this affects \
             cost only, the accuracy guarantee does not depend on it"
        );
        let computed = AssumedDataFact {
            sources: vec!["requests_total".into()],
            assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
                column: None,
                assumed_range: ValueMagnitudeRange {
                    min_abs: 1.0,
                    max_abs: 1e9,
                },
            },
        };
        assert_eq!(
            computed.to_string(),
            "assumed data fact: a DDSketch state folds values computed from source \
             requests_total, whose magnitudes no source declares, so it is costed for \
             magnitudes in [1, 1000000000]; this affects cost only, the accuracy guarantee \
             does not depend on it"
        );
        let in_order = AssumedDataFact {
            sources: vec!["a_total".into(), "b_total".into()],
            assumption: DataFactAssumption::InOrderArrival,
        };
        assert_eq!(
            in_order.to_string(),
            "assumed data fact: the data arrival declares no max_out_of_order_ms, so the \
             samples of sources a_total, b_total that an ingestion-time rate, increase or irate \
             state reads are taken to arrive in timestamp order; if this does not hold, answers \
             may be wrong by an amount no accuracy target bounds (a late sample can be read as \
             a counter reset), or ingestion may fail"
        );
        // A state whose producer scans no source names the data workload.
        let no_source = AssumedDataFact {
            sources: vec![],
            assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
                column: None,
                assumed_range: ValueMagnitudeRange {
                    min_abs: 1.0,
                    max_abs: 1e9,
                },
            },
        };
        assert_eq!(
            no_source.to_string(),
            "assumed data fact: a DDSketch state folds values computed from the data workload, \
             whose magnitudes no source declares, so it is costed for magnitudes in \
             [1, 1000000000]; this affects cost only, the accuracy guarantee does not depend on it"
        );
    }

    /// The uniform rows-per-value assumption names the column and affects
    /// cost only.
    #[test]
    fn the_uniform_rows_per_value_warning_names_the_column() {
        let uniform = AssumedDataFact {
            sources: vec!["auth".into()],
            assumption: DataFactAssumption::UniformRowsPerValue {
                column: "host".into(),
            },
        };
        assert!(!uniform.accuracy_target_depends_on_it());
        assert_eq!(
            uniform.to_string(),
            "assumed data fact: source auth declares no zipf_exponent_per_label for host, so \
             an IN-list keeping k of its N values is costed as keeping k/N of the rows; this \
             affects cost only, the accuracy guarantee does not depend on it"
        );
        assert_eq!(
            serde_json::to_value(&uniform.assumption).unwrap(),
            serde_json::json!({"uniform_rows_per_value": {"column": "host"}})
        );
    }
}
