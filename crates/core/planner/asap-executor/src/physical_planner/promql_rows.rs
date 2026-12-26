//! A bounded PromQL source row carries the entire label set, not just labels
//! mentioned by the query. The source adapter owns this lossless encoding
//! ([`crate::series_identity`]); this module adds the source-row
//! fixture the Planner's own tests build rows with.
#[cfg(any(test, feature = "test-support"))]
use super::*;
#[cfg(feature = "test-support")]
pub use crate::series_identity::{
    decode_series_identity, encode_series_identity, series_identity_pairs, series_identity_retain,
    series_identity_without, LabelPair, SERIES_IDENTITY_COLUMN,
};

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
    use crate::series_identity::{encode_series_identity, SERIES_IDENTITY_COLUMN};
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
