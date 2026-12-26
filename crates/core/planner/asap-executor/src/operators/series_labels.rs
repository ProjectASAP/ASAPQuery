//! PromQL label-set rewriting and binary operators over rows that carry a
//! series identity or plain label columns.
use super::*;
use crate::expressions::binary::BinaryOpKind;
use crate::expressions::binary::BinaryOperator;
use crate::physical_planner::promql_rows::{
    decode_series_identity, encode_series_identity, series_identity_pairs, series_identity_retain,
    LabelPair,
};
use crate::values::arrow_columns::{float64_array, text_dictionary_array, timestamp_array};
use planner_types::ir::operator::VectorMatchKind;
use planner_types::ir::schema::PROMQL_SERIES_IDENTITY;

pub(super) type Labels = BTreeMap<String, String>;

/// What a PromQL relabel ([`Operator::series_relabel`]) writes to its
/// destination label.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RelabelValue {
    /// A constant (`histogram_quantiles`' quantile label).
    Constant(String),
    /// `label_replace`: `replacement` expanded (`$1`, `${name}`) with the
    /// captures of the fully anchored `regex` over the `source` label (an
    /// absent label reads as empty); a series it does not match is
    /// unchanged.
    Replace {
        source: String,
        regex: String,
        replacement: String,
    },
    /// `label_join`: the `sources` labels' values joined by `separator`.
    Join {
        separator: String,
        sources: Vec<String>,
    },
}

/// Where a row's label set lives: the encoded series identity when present,
/// otherwise the non-empty Utf8 label columns. The one numeric column is the
/// sample value, whatever an aggregate named it: Float64, or Int64 for a
/// count (`count without (instance) (m)` answers `{job="a"} 3` as Int64,
/// as `count by (job) (m)` does). A label rewrite carries the value as it
/// is; an operator that computes on it reads it with [`float_layout`].
#[derive(Clone, Debug)]
pub(super) struct Layout {
    pub(super) identity: Option<usize>,
    pub(super) labels: Vec<usize>,
    pub(super) value: usize,
}

pub(super) fn layout(input: &SchemaRef) -> Result<Layout, Error> {
    let mut identity = None;
    let mut labels = Vec::new();
    let mut value = None;
    for (i, field) in input.fields.iter().enumerate() {
        match plain(input, i)? {
            (DataType::Utf8, false) if field.name == PROMQL_SERIES_IDENTITY => identity = Some(i),
            (DataType::Utf8, _) if field.name != PROMQL_SERIES_IDENTITY => labels.push(i),
            (DataType::Float64 | DataType::Int64, false) if value.is_none() => value = Some(i),
            (DataType::Timestamp, false) if input.time_index == Some(i) => {}
            _ => return Err(invalid("PromQL vector requires labels, time and one value")),
        }
    }
    Ok(Layout {
        identity,
        labels,
        value: value.ok_or_else(|| invalid("PromQL vector requires one value"))?,
    })
}

/// [`layout`] for an operator that computes on the sample value (a binary
/// operator, `histogram_quantile`, `label_replace`): it reads and writes
/// the value as Float64, so an Int64 count is refused.
pub(super) fn float_layout(input: &SchemaRef) -> Result<Layout, Error> {
    let layout = layout(input)?;
    if plain(input, layout.value)?.0 != &DataType::Float64 {
        return Err(invalid("PromQL vector value must be Float64 here"));
    }
    Ok(layout)
}

impl Layout {
    #[cfg(test)]
    pub(super) fn read(&self, input: &SchemaRef, row: &[Value]) -> Result<Labels, Error> {
        if let Some(i) = self.identity {
            let Value::Utf8(encoded) = &row[i] else {
                return Err(invalid("series identity must be Utf8"));
            };
            let mut labels = decode_series_identity(encoded)?;
            // PromQL treats an empty label value as an absent label.
            labels.retain(|_, v| !v.is_empty());
            return Ok(labels);
        }
        let mut labels = Labels::new();
        for &i in &self.labels {
            match &row[i] {
                Value::Utf8(v) if !v.is_empty() => {
                    labels.insert(input.fields[i].name.clone(), v.to_string());
                }
                Value::Utf8(_) | Value::Null => {}
                _ => return Err(invalid("label must be Utf8")),
            }
        }
        Ok(labels)
    }

    /// Replace the row's labels; a label column absent from `labels` is empty.
    #[cfg(test)]
    pub(super) fn write(
        &self,
        input: &SchemaRef,
        row: &mut [Value],
        labels: &Labels,
    ) -> Result<(), Error> {
        if let Some(i) = self.identity {
            let encoded = encode_series_identity(labels)?;
            row[i] = Value::Utf8(encoded.into());
        }
        for &i in &self.labels {
            let value = labels.get(&input.fields[i].name).map_or("", String::as_str);
            row[i] = Value::Utf8(value.into());
        }
        Ok(())
    }
}

impl Operator {
    /// PromQL `label_replace` / `label_join`, or a constant label: each
    /// series of `input` with its `destination` label set to `value`; an
    /// empty value removes the label. Two series of different label sets
    /// that end with one label set are an error, as in Prometheus.
    pub(crate) fn series_relabel(
        input: SchemaRef,
        output: SchemaRef,
        destination: String,
        value: RelabelValue,
    ) -> Result<Self, Error> {
        // Prometheus uses UTF-8 label validation; Rust strings are already UTF-8.
        if destination.is_empty() || destination == PROMQL_SERIES_IDENTITY {
            return Err(invalid("invalid or reserved destination label name"));
        }
        float_layout(&input)?;
        let out = float_layout(&output)?;
        if input
            .fields
            .iter()
            .filter(|field| field.name != destination)
            .any(|field| !output.fields.contains(field))
        {
            return Err(invalid(
                "label rewrite must preserve non-destination input columns",
            ));
        }

        if out.identity.is_none()
            && !out
                .labels
                .iter()
                .any(|&i| output.fields[i].name == destination)
        {
            return Err(invalid("label rewrite destination missing from output"));
        }
        if let RelabelValue::Replace { regex, .. } = &value {
            crate::expressions::promql_anchored_regex(regex)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        Ok(Self {
            kind: Kind::SeriesRelabel { destination, value },
            inputs: vec![input],
            output,
        })
    }

    /// Rewrite each row's label set to PromQL's matching labels: `On` keeps
    /// only `labels`; `Ignoring` drops `labels` and the metric name.
    pub fn series_labels(
        input: SchemaRef,
        kind: VectorMatchKind,
        labels: Vec<String>,
    ) -> Result<Self, Error> {
        layout(&input)?;
        Ok(Self {
            kind: Kind::SeriesLabels {
                kind,
                labels,
                unique: false,
            },
            inputs: vec![input.clone()],
            output: input,
        })
    }

    /// Drop the metric name from each row's label set, as PromQL arithmetic
    /// with a literal does. Unlike matching labels, the result is itself a
    /// vector, so two rows that become equal are an error, as in Prometheus.
    pub fn series_without_name(input: SchemaRef) -> Result<Self, Error> {
        layout(&input)?;
        Ok(Self {
            kind: Kind::SeriesLabels {
                kind: VectorMatchKind::Ignoring,
                labels: vec![],
                unique: true,
            },
            inputs: vec![input.clone()],
            output: input,
        })
    }

    /// PromQL `histogram_quantile` over classic buckets: one histogram per
    /// label set other than the `le` column's label. The result drops `le`,
    /// `__name__` and the time column; its value is the quantile.
    pub fn series_histogram_quantile(input: SchemaRef, q: f64, le: usize) -> Result<Self, Error> {
        let layout = float_layout(&input)?;
        if !layout.labels.contains(&le) {
            return Err(invalid("histogram bucket bound must be a label column"));
        }
        let mut fields = (0..input.fields.len())
            .filter(|&i| i != le && i != layout.value && Some(i) != input.time_index)
            .map(|i| input.fields[i].clone())
            .collect::<Vec<_>>();
        fields.push(input.fields[layout.value].clone());
        Ok(Self {
            kind: Kind::SeriesHistogramQuantile {
                quantile: q.to_bits(),
                le,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }

    /// A PromQL binary operator with Prometheus' matching, metric-name, and
    /// duplicate rules. `scalars` marks the operands that are one-row PromQL
    /// scalars, such as a literal or `scalar(x)`, rather than vectors.
    /// Vectors match by `operator.vector_match`; `None` matches all labels
    /// but the name. The result has the vector operand's schema, the left one
    /// between vectors; label columns without a series identity must hold
    /// every label the result can take from the right side.
    pub fn series_binary(
        left: SchemaRef,
        right: SchemaRef,
        operator: BinaryOperator,
        scalars: [bool; 2],
    ) -> Result<Self, Error> {
        use planner_types::ir::operator::{GroupSide, PromQLVectorSetOpKind};
        use planner_types::ir::scalar::CompareOpKind::*;
        let vectors = scalars == [false, false];
        let valid = match &operator.kind {
            BinaryOpKind::Arithmetic(_) => true,
            BinaryOpKind::CompareBool(op) => matches!(op, Eq | Ne | Lt | Le | Gt | Ge),
            // Prometheus requires `bool` between two scalars.
            BinaryOpKind::Compare(op) => {
                matches!(op, Eq | Ne | Lt | Le | Gt | Ge) && scalars != [true, true]
            }
            BinaryOpKind::Set(_) => vectors,
        };
        let grouping = operator
            .vector_match
            .as_ref()
            .and_then(|m| m.grouping.as_ref());
        // The frontend records a `bool` modifier as default matching.
        let default_match = operator.vector_match.as_ref().is_none_or(|m| {
            m.kind == VectorMatchKind::Ignoring && m.labels.is_empty() && m.grouping.is_none()
        });
        if !valid
            || (!vectors && !default_match)
            || (grouping.is_some() && matches!(operator.kind, BinaryOpKind::Set(_)))
        {
            return Err(invalid("unsupported PromQL binary operation"));
        }
        for (schema, scalar) in [(&left, scalars[0]), (&right, scalars[1])] {
            if scalar {
                if schema.fields.len() != 1 || plain(schema, 0)? != (&DataType::Float64, false) {
                    return Err(invalid("PromQL scalar operand must be one Float64 value"));
                }
            } else {
                float_layout(schema)?;
            }
        }
        let mut output = if scalars == [true, false] {
            (*right).clone()
        } else {
            (*left).clone()
        };
        if vectors {
            let r = layout(&right)?;
            let right_rows = matches!(operator.kind, BinaryOpKind::Set(PromQLVectorSetOpKind::Or))
                || matches!(grouping, Some(g) if g.side == GroupSide::Right);
            let mut additions = Vec::new();
            if right_rows {
                additions.extend(
                    r.labels
                        .iter()
                        .chain(r.identity.iter())
                        .map(|&i| right.fields[i].clone()),
                );
            }
            if let Some(grouping) = grouping {
                additions.extend(
                    grouping
                        .labels
                        .iter()
                        .map(|name| result_field(name, DataType::Utf8, true)),
                );
            }
            for field in additions {
                if !output.fields.iter().any(|f| f.name == field.name) {
                    output.fields.push(field);
                }
            }
            let or = matches!(operator.kind, BinaryOpKind::Set(PromQLVectorSetOpKind::Or));
            if or && left.time_index.is_some() && right.time_index.is_none() {
                return Err(invalid("PromQL binary right row requires a timestamp"));
            }
        }
        let output = Arc::new(output);
        Ok(Self {
            kind: Kind::SeriesBinary { operator, scalars },
            inputs: vec![left, right],
            output,
        })
    }
}

/// PromQL's matching signature: `on` keeps only the listed labels; `ignoring`
/// drops them and the metric name.
pub(super) fn signature(kind: &VectorMatchKind, names: &[String], mut labels: Labels) -> Labels {
    match kind {
        VectorMatchKind::On => labels.retain(|k, _| names.contains(k)),
        VectorMatchKind::Ignoring => labels.retain(|k, _| k != "__name__" && !names.contains(k)),
    }
    labels
}

/// The bytes a label set is charged: 64 per label plus its name and value.
pub(super) fn label_bytes<Text: AsRef<str>>(labels: &BTreeMap<Text, Text>) -> usize {
    labels
        .iter()
        .map(|(k, v)| 64 + k.as_ref().len() + v.as_ref().len())
        .sum()
}

pub(super) fn apply(
    operator: &BinaryOperator,
    left: f64,
    right: f64,
) -> Result<Option<f64>, Error> {
    let unmatched = BinaryOperator {
        vector_match: None,
        ..operator.clone()
    };
    match crate::expressions::arithmetic::evaluate_binary(&unmatched, left, right)? {
        Value::Float64(value) => Ok(Some(value)),
        Value::Bool(keep) => Ok(keep.then_some(left)),
        _ => Err(invalid("PromQL binary result must be a number")),
    }
}

/// A bucket bound as Go's `strconv.ParseFloat` reads it, except hex floats:
/// an out-of-range literal is an error, not an infinity.
pub(super) fn parse_bound(text: &str) -> Option<f64> {
    let bound = text.parse::<f64>().ok()?;
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let infinite = ["inf", "infinity"]
        .iter()
        .any(|word| unsigned.eq_ignore_ascii_case(word));
    (bound.is_finite() || bound.is_nan() || infinite).then_some(bound)
}

/// One operand's series: each row's label set (by its label source, a
/// series identity or a tuple of label columns, read once per batch), its
/// value and its time.
struct SeriesRows {
    /// Each row's label source.
    source_of_row: Vec<u32>,
    /// Each source's label set, as `Layout::read` reads it.
    sets: Vec<Labels>,
    /// Each row's value.
    values: arrow::array::Float64Array,
    /// Each row's time, when the schema has a time column.
    times: Option<arrow::array::TimestampMillisecondArray>,
}

impl SeriesRows {
    fn labels(&self, row: usize) -> &Labels {
        &self.sets[self.source_of_row[row] as usize]
    }
    fn value(&self, row: usize) -> f64 {
        self.values.value(row)
    }
    fn time(&self, row: usize) -> Option<i64> {
        self.times.as_ref().map(|times| times.value(row))
    }
    fn len(&self) -> usize {
        self.source_of_row.len()
    }
}

/// Each row's label source and each source's label set (`Layout::read`):
/// the parsed series identity (empty values dropped), or the non-empty label
/// columns.
pub(super) fn label_sources(
    batch: &Batch,
    layout: &Layout,
    schema: &SchemaRef,
) -> Result<(Vec<u32>, Vec<Labels>), Error> {
    use arrow::array::StringArray;
    let rows = batch.num_rows();
    match layout.identity {
        Some(identity) => {
            let dictionary = text_dictionary_array(batch.column(identity))
                .expect("batch text columns are dictionaries");
            let texts = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("dictionaries over strings");
            let keys = dictionary.keys();
            let mut source_of_entry = ahash::AHashMap::<u32, u32>::new();
            let mut sets = Vec::new();
            let mut source_of_row = Vec::with_capacity(rows);
            for row in 0..rows {
                let entry = keys.value(row);
                let source = match source_of_entry.get(&entry) {
                    Some(&source) => source,
                    None => {
                        let mut labels = decode_series_identity(texts.value(entry as usize))?;
                        // PromQL treats an empty label value as an absent label.
                        labels.retain(|_, v| !v.is_empty());
                        sets.push(labels);
                        let source = (sets.len() - 1) as u32;
                        source_of_entry.insert(entry, source);
                        source
                    }
                };
                source_of_row.push(source);
            }
            Ok((source_of_row, sets))
        }
        None => {
            let mut table = super::group_table::GroupTable::new(layout.labels.clone());
            let source_of_row = table.group_ids(batch)?;
            let sets = (0..table.len() as u32)
                .map(|group| {
                    let mut labels = Labels::new();
                    for (index, &column) in layout.labels.iter().enumerate() {
                        match table.label(group, index) {
                            Value::Utf8(v) if !v.is_empty() => {
                                labels.insert(schema.fields[column].name.clone(), v.to_string());
                            }
                            Value::Utf8(_) | Value::Null => {}
                            _ => return Err(invalid("label must be Utf8")),
                        }
                    }
                    Ok(labels)
                })
                .collect::<Result<Vec<_>, Error>>()?;
            Ok((source_of_row, sets))
        }
    }
}

/// Each row's distinct source in `batch`'s series identity column
/// `identity`, and each source's identity rewritten to its matching
/// signature ([`signature`], empty values dropped), as text: the identity
/// [`label_sources`] then [`encode_series_identity`] give, without
/// decoding the labels.
fn rewritten_identities(
    batch: &Batch,
    identity: usize,
    kind: &VectorMatchKind,
    names: &[String],
) -> Result<(Vec<u32>, Vec<String>), Error> {
    let keep = |name: &str| match kind {
        VectorMatchKind::On => names.iter().any(|kept| kept == name),
        VectorMatchKind::Ignoring => {
            name != "__name__" && !names.iter().any(|dropped| dropped == name)
        }
    };
    let (source_of_row, sources) = identity_sources(batch, identity);
    let identities = sources
        .iter()
        .map(|text| series_identity_retain(text, keep, false))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((source_of_row, identities))
}

fn series_rows(batch: &Batch, schema: &SchemaRef) -> Result<SeriesRows, Error> {
    let layout = layout(schema)?;
    let (source_of_row, sets) = label_sources(batch, &layout, schema)?;
    let values = float64_array(batch.column(layout.value))
        .cloned()
        .ok_or_else(|| invalid("vector value must be Float64"))?;
    let times = schema.time_index.map(|index| {
        timestamp_array(batch.column(index))
            .expect("series timestamps are timestamps")
            .clone()
    });
    Ok(SeriesRows {
        source_of_row,
        sets,
        values,
        times,
    })
}

/// A dictionary text column with row `i` holding `texts[i]`.
fn interned_texts(texts: impl Iterator<Item = String>) -> Result<arrow::array::ArrayRef, Error> {
    let mut codes = ahash::AHashMap::<String, u32>::new();
    let mut values: Vec<String> = Vec::new();
    let keys = texts
        .map(|text| {
            let next = values.len() as u32;
            *codes.entry(text.clone()).or_insert_with(|| {
                values.push(text);
                next
            })
        })
        .collect::<arrow::array::UInt32Array>();
    Ok(Arc::new(
        arrow::array::DictionaryArray::<arrow::datatypes::UInt32Type>::try_new(
            keys,
            Arc::new(arrow::array::StringArray::from(values)),
        )
        .map_err(|e| invalid(&e.to_string()))?,
    ))
}

/// The batch of `output` holding `rows`, each (time, label set, value),
/// written as `Layout::write` writes a label set: the identity as the set's
/// canonical text, each label column its label or empty.
fn render(output: &SchemaRef, rows: &[(Option<i64>, Labels, f64)]) -> Result<Batch, Error> {
    let to = layout(output)?;
    let mut arrays: Vec<Option<arrow::array::ArrayRef>> = vec![None; output.fields.len()];
    if let Some(identity) = to.identity {
        arrays[identity] = Some(interned_texts(
            rows.iter()
                .map(|(_, labels, _)| encode_series_identity(labels))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter(),
        )?);
    }
    for &column in &to.labels {
        let name = &output.fields[column].name;
        arrays[column] =
            Some(interned_texts(rows.iter().map(|(_, labels, _)| {
                labels.get(name).cloned().unwrap_or_default()
            }))?);
    }
    if let Some(index) = output.time_index {
        arrays[index] = Some(Arc::new(
            rows.iter()
                .map(|(time, _, _)| *time)
                .collect::<arrow::array::TimestampMillisecondArray>(),
        ));
    }
    arrays[to.value] = Some(Arc::new(arrow::array::Float64Array::from_iter_values(
        rows.iter().map(|(_, _, value)| *value),
    )));
    let arrays = arrays
        .into_iter()
        .map(|array| {
            array.ok_or_else(|| invalid("PromQL vector requires labels, time and one value"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Batch::from_parts(
        output.clone(),
        arrays,
        vec![None; output.fields.len()],
        rows.len(),
    )
}

pub(super) fn execute<'a>(
    operator: &'a Operator,
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let right = match operator.kind {
        Kind::SeriesBinary { .. } => {
            Some(inputs.pop().ok_or_else(|| invalid("missing right input"))?)
        }
        _ => None,
    };
    let left = inputs.pop().ok_or_else(|| invalid("missing left input"))?;
    if let Kind::SeriesLabels {
        kind,
        labels,
        unique,
    } = &operator.kind
    {
        return Ok(futures::stream::once(rewrite_label_sets(
            left, operator, kind, labels, *unique, context,
        ))
        .boxed_local());
    }
    Ok(futures::stream::once(async move {
        let mut work = Cooperative::new(&context);
        let mut workspace = Workspace::new(&context)?;
        let output = &operator.output;
        let left = collect_batch(left, &operator.inputs[0], &context).await?;
        let result = match (&operator.kind, right) {
            (
                Kind::SeriesBinary {
                    operator: binary,
                    scalars,
                },
                Some(right),
            ) => {
                let right = collect_batch(right, &operator.inputs[1], &context).await?;
                series_binary(
                    operator,
                    binary,
                    *scalars,
                    [&left.batch, &right.batch],
                    &mut work,
                    &mut workspace,
                )
                .await?
            }
            (Kind::SeriesRelabel { destination, value }, None) => {
                let rows = series_rows(&left.batch, &operator.inputs[0])?;
                let regex = match value {
                    RelabelValue::Replace { regex, .. } => Some(
                        crate::expressions::promql_anchored_regex(regex)
                            .map_err(|e| invalid(&e.to_string()))?,
                    ),
                    _ => None,
                };
                // Each source's relabelled set, once.
                let relabelled = rows
                    .sets
                    .iter()
                    .map(|labels| {
                        let mut labels = labels.clone();
                        let label = |name: &String| labels.get(name).map_or("", String::as_str);
                        let rewritten = match (value, &regex) {
                            (RelabelValue::Constant(text), _) => Some(text.clone()),
                            (
                                RelabelValue::Replace {
                                    source,
                                    replacement,
                                    ..
                                },
                                Some(regex),
                            ) => regex.captures(label(source)).map(|captures| {
                                let mut value = String::new();
                                captures.expand(replacement, &mut value);
                                value
                            }),
                            (RelabelValue::Join { separator, sources }, _) => Some(
                                sources
                                    .iter()
                                    .map(label)
                                    .collect::<Vec<_>>()
                                    .join(separator),
                            ),
                            (RelabelValue::Replace { .. }, None) => unreachable!("compiled regex"),
                        };
                        if let Some(value) = rewritten {
                            if value.is_empty() {
                                labels.remove(destination);
                            } else {
                                labels.insert(destination.clone(), value);
                            }
                        }
                        labels
                    })
                    .collect::<Vec<_>>();
                // Each source's relabelled set as an id, one id per distinct
                // set. Two sources sharing an id are one series twice, an
                // error where both have a sample at one time: relabelling
                // `m{src="a"}` and `m{src="b"}` to drop `src` fails at a
                // step both are present.
                let mut id_of_set = ahash::AHashMap::<&Labels, u32>::new();
                let set_id: Vec<u32> = relabelled
                    .iter()
                    .map(|labels| {
                        let next = id_of_set.len() as u32;
                        *id_of_set.entry(labels).or_insert(next)
                    })
                    .collect();
                if id_of_set.len() < relabelled.len() {
                    // The source of each (time, set id) so far: rows of one
                    // source are samples of one series.
                    let mut source_of_output = ahash::AHashMap::new();
                    for row in 0..rows.len() {
                        let source = rows.source_of_row[row];
                        if *source_of_output
                            .entry((rows.time(row), set_id[source as usize]))
                            .or_insert(source)
                            != source
                        {
                            return Err(invalid(
                                "vector cannot contain metrics with the same labelset",
                            ));
                        }
                    }
                }
                let mut out = Vec::with_capacity(rows.len());
                for row in 0..rows.len() {
                    let labels = &relabelled[rows.source_of_row[row] as usize];
                    workspace.grow(label_bytes(labels) + 32)?;
                    out.push((rows.time(row), labels.clone(), rows.value(row)));
                }
                work.checkpoint_rows(rows.len()).await?;
                render(output, &out)?
            }
            (Kind::SeriesHistogramQuantile { quantile, le }, None) => {
                let input = &operator.inputs[0];
                let rows = series_rows(&left.batch, input)?;
                let bucket = &input.fields[*le].name;
                let mut histograms = BTreeMap::<Labels, Vec<(f64, f64)>>::new();
                for row in 0..rows.len() {
                    let mut set = rows.labels(row).clone();
                    // Prometheus skips a series whose `le` is not a float.
                    let Some(bound) = set.remove(bucket).and_then(|v| parse_bound(&v)) else {
                        continue;
                    };
                    workspace.grow(
                        64 + set
                            .iter()
                            .map(|(k, v)| 64 + k.len() + v.len())
                            .sum::<usize>(),
                    )?;
                    // The histogram identity keeps `__name__`; only the result drops it.
                    histograms
                        .entry(set)
                        .or_default()
                        .push((bound, rows.value(row)));
                }
                work.checkpoint_rows(rows.len()).await?;
                let q = f64::from_bits(*quantile);
                let mut seen = std::collections::BTreeSet::new();
                let mut out = Vec::new();
                for (mut set, buckets) in histograms {
                    work.checkpoint().await?;
                    set.remove("__name__");
                    let value = range_function::bucket_quantile(q, buckets, &context).await?;
                    if !seen.insert(set.clone()) {
                        return Err(invalid(
                            "vector cannot contain metrics with the same labelset",
                        ));
                    }
                    out.push((None, set, value));
                }
                render(output, &out)?
            }
            _ => return Err(invalid("series label operator inputs mismatch")),
        };
        workspace.grow(result.memory_bytes())?;
        Ok(result)
    })
    .boxed_local())
}

/// The value of a PromQL scalar operand: its one row's value.
fn scalar_value(batch: &Batch) -> Result<f64, Error> {
    if batch.num_rows() != 1 {
        return Err(invalid("PromQL scalar operand must have one row"));
    }
    match decoded(batch, 0)?.remove(0) {
        Value::Float64(value) => Ok(value),
        _ => Err(invalid("PromQL scalar must be Float64")),
    }
}

/// `Kind::SeriesBinary` over the operands' batches: the row operator's
/// matching, computed from each row's label set, value and time.
/// A PromQL binary operator: on the series identities' text, matched by
/// integer ids ([`series_binary_on_identities`]), when every vector has a
/// series identity and no `group_left`/`group_right` copies labels;
/// otherwise on decoded label sets ([`series_binary_on_label_sets`]).
async fn series_binary(
    operator: &Operator,
    binary: &BinaryOperator,
    scalars: [bool; 2],
    batches: [&Batch; 2],
    work: &mut Cooperative,
    workspace: &mut Workspace,
) -> Result<Batch, Error> {
    let copies_labels = binary
        .vector_match
        .as_ref()
        .and_then(|m| m.grouping.as_ref())
        .is_some_and(|g| !g.labels.is_empty());
    let identity_layouts = scalars != [true, true]
        && layout(&operator.output)?.identity.is_some()
        && (0..2).all(|side| {
            scalars[side] || layout(&operator.inputs[side]).is_ok_and(|l| l.identity.is_some())
        });
    if identity_layouts && !copies_labels {
        return series_binary_on_identities(operator, binary, scalars, batches, work, workspace)
            .await;
    }
    series_binary_on_label_sets(operator, binary, scalars, batches, work, workspace).await
}

/// The value of label `name` among a series identity's `pairs`
/// ([`series_identity_pairs`]); empty when it has none.
fn label_value(pairs: &[LabelPair<'_>], name: &str) -> String {
    pairs
        .iter()
        .find(|(label, _)| label == name)
        .map_or_else(String::new, |(_, value)| value.to_string())
}

/// Texts numbered in the order first seen: equal texts, one id.
#[derive(Default)]
struct TextIds {
    id_of: ahash::AHashMap<Arc<str>, u32>,
    texts: Vec<Arc<str>>,
}

impl TextIds {
    fn id(&mut self, text: String) -> u32 {
        if let Some(&id) = self.id_of.get(text.as_str()) {
            return id;
        }
        let id = self.texts.len() as u32;
        let text: Arc<str> = text.into();
        self.texts.push(text.clone());
        self.id_of.insert(text, id);
        id
    }
}

/// Each row's distinct series identity (numbered in the order first seen)
/// and each one's text, read once from the identity column's dictionary.
fn identity_sources(batch: &Batch, identity: usize) -> (Vec<u32>, Vec<&str>) {
    use arrow::array::{Array, StringArray};
    let dictionary =
        text_dictionary_array(batch.column(identity)).expect("batch text columns are dictionaries");
    let texts = dictionary
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dictionaries over strings");
    let keys = dictionary.keys().values();
    let mut sources = Vec::new();
    let mut new_source = |entry: u32| {
        sources.push(texts.value(entry as usize));
        sources.len() as u32 - 1
    };
    // A slot per entry when the dictionary is not much larger than the
    // batch (a slice of a large batch keeps the whole dictionary), as
    // `GroupTable` does; otherwise a map.
    let source_of_row = if crate::values::arrow_columns::dense_dictionary(texts.len(), keys.len()) {
        let mut source_of_entry = vec![u32::MAX; texts.len()];
        keys.iter()
            .map(|&entry| {
                let slot = &mut source_of_entry[entry as usize];
                if *slot == u32::MAX {
                    *slot = new_source(entry);
                }
                *slot
            })
            .collect()
    } else {
        let mut source_of_entry = ahash::AHashMap::<u32, u32>::new();
        keys.iter()
            .map(|&entry| {
                *source_of_entry
                    .entry(entry)
                    .or_insert_with(|| new_source(entry))
            })
            .collect()
    };
    (source_of_row, sources)
}

/// One operand's rows keyed by integer ids: each row's identity source, and
/// per source its matching-signature id and its output identity id.
struct KeyedRows<'b> {
    source_of_row: Vec<u32>,
    signature_of_source: Vec<u32>,
    output_of_source: Vec<u32>,
    values: &'b arrow::array::Float64Array,
    times: Option<&'b arrow::array::TimestampMillisecondArray>,
}

impl KeyedRows<'_> {
    fn signature(&self, row: usize) -> u32 {
        self.signature_of_source[self.source_of_row[row] as usize]
    }
    fn output(&self, row: usize) -> u32 {
        self.output_of_source[self.source_of_row[row] as usize]
    }
}

/// `batch`'s rows keyed: each distinct identity's signature (the labels
/// `signature_keeps` keeps, empty values dropped) interned in `signatures`
/// and its output identity (the labels `output_keeps` keeps, empty values
/// dropped) interned in `outputs`, each computed once on the text.
fn keyed_rows<'b>(
    batch: &'b Batch,
    schema: &SchemaRef,
    signature_keeps: &dyn Fn(&str) -> bool,
    output_keeps: &dyn Fn(&str) -> bool,
    signatures: &mut TextIds,
    outputs: &mut TextIds,
    workspace: &mut Workspace,
) -> Result<KeyedRows<'b>, Error> {
    let layout = float_layout(schema)?;
    let identity = layout.identity.expect("checked by the caller");
    let (source_of_row, sources) = identity_sources(batch, identity);
    let mut signature_of_source = Vec::with_capacity(sources.len());
    let mut output_of_source = Vec::with_capacity(sources.len());
    for text in &sources {
        workspace.grow(2 * (64 + text.len()))?;
        signature_of_source.push(signatures.id(series_identity_retain(
            text,
            signature_keeps,
            false,
        )?));
        output_of_source.push(outputs.id(series_identity_retain(text, output_keeps, false)?));
    }
    Ok(KeyedRows {
        source_of_row,
        signature_of_source,
        output_of_source,
        values: float64_array(batch.column(layout.value))
            .ok_or_else(|| invalid("vector value must be Float64"))?,
        times: schema.time_index.map(|index| {
            timestamp_array(batch.column(index)).expect("series timestamps are timestamps")
        }),
    })
}

/// The batch of `output` holding `rows`, each (time, output identity id,
/// value), the identity column a dictionary over the identities the rows
/// use in the order first used, and each label column its label's value.
fn render_identities(
    output: &SchemaRef,
    rows: &[(Option<i64>, u32, f64)],
    outputs: &TextIds,
) -> Result<Batch, Error> {
    use arrow::array::{DictionaryArray, StringArray, UInt32Array};
    let to = layout(output)?;
    let identity = to.identity.expect("checked by the caller");
    let mut code_of_id = vec![u32::MAX; outputs.texts.len()];
    let mut used: Vec<u32> = Vec::new();
    let keys = UInt32Array::from_iter_values(rows.iter().map(|&(_, id, _)| {
        let code = &mut code_of_id[id as usize];
        if *code == u32::MAX {
            *code = used.len() as u32;
            used.push(id);
        }
        *code
    }));
    let mut arrays: Vec<Option<arrow::array::ArrayRef>> = vec![None; output.fields.len()];
    if !to.labels.is_empty() {
        let pairs = used
            .iter()
            .map(|&id| series_identity_pairs(&outputs.texts[id as usize]))
            .collect::<Result<Vec<_>, _>>()?;
        for &column in &to.labels {
            let name = &output.fields[column].name;
            arrays[column] = Some(interned_texts(
                keys.values()
                    .iter()
                    .map(|&code| label_value(&pairs[code as usize], name)),
            )?);
        }
    }
    let texts = StringArray::from_iter_values(used.iter().map(|&id| &*outputs.texts[id as usize]));
    arrays[identity] = Some(Arc::new(
        DictionaryArray::<arrow::datatypes::UInt32Type>::try_new(keys, Arc::new(texts))
            .map_err(|e| invalid(&e.to_string()))?,
    ));
    if let Some(index) = output.time_index {
        arrays[index] = Some(Arc::new(
            rows.iter()
                .map(|(time, _, _)| *time)
                .collect::<arrow::array::TimestampMillisecondArray>(),
        ));
    }
    arrays[to.value] = Some(Arc::new(arrow::array::Float64Array::from_iter_values(
        rows.iter().map(|(_, _, value)| *value),
    )));
    let arrays = arrays
        .into_iter()
        .map(|array| {
            array.ok_or_else(|| invalid("PromQL vector requires labels, time and one value"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Batch::from_parts(
        output.clone(),
        arrays,
        vec![None; output.fields.len()],
        rows.len(),
    )
}

/// [`series_binary_on_label_sets`] on series identities: each distinct
/// identity of an operand gets, once, the id of its matching signature and
/// of the identity its output row carries, both computed on the identity's
/// text (`series_identity_retain`); rows then match and are checked for
/// duplicates on those `u32` ids. Answers, identity texts and errors are
/// the label-set path's.
async fn series_binary_on_identities(
    operator: &Operator,
    binary: &BinaryOperator,
    scalars: [bool; 2],
    batches: [&Batch; 2],
    work: &mut Cooperative,
    workspace: &mut Workspace,
) -> Result<Batch, Error> {
    use planner_types::ir::operator::{GroupSide, PromQLVectorSetOpKind};
    let output = &operator.output;
    let drops_name = matches!(
        binary.kind,
        BinaryOpKind::Arithmetic(_) | BinaryOpKind::CompareBool(_)
    );
    let mut signatures = TextIds::default();
    let mut outputs = TextIds::default();
    let every = |_: &str| true;
    if scalars[0] || scalars[1] {
        let (constant, vector, schema) = if scalars[0] {
            (scalar_value(batches[0])?, batches[1], &operator.inputs[1])
        } else {
            (scalar_value(batches[1])?, batches[0], &operator.inputs[0])
        };
        let keeps = |name: &str| !(drops_name && name == "__name__");
        let rows = keyed_rows(
            vector,
            schema,
            &every,
            &keeps,
            &mut signatures,
            &mut outputs,
            workspace,
        )?;
        let mut seen = ahash::AHashSet::new();
        let (mut kept, mut computed_values, mut rendered) = (Vec::new(), Vec::new(), Vec::new());
        for row in 0..rows.source_of_row.len() {
            let value = rows.values.value(row);
            let (l, r) = if scalars[0] {
                (constant, value)
            } else {
                (value, constant)
            };
            let Some(mut computed) = apply(binary, l, r)? else {
                continue;
            };
            // A filter keeps the vector's value, even on the right.
            if matches!(binary.kind, BinaryOpKind::Compare(_)) {
                computed = value;
            }
            if !seen.insert(rows.output(row)) {
                return Err(invalid(
                    "vector cannot contain metrics with the same labelset",
                ));
            }
            if drops_name {
                rendered.push((
                    rows.times.map(|times| times.value(row)),
                    rows.output(row),
                    computed,
                ));
            }
            workspace.grow(32)?;
            kept.push(row as u32);
            computed_values.push(computed);
        }
        work.checkpoint_rows(rows.source_of_row.len()).await?;
        if drops_name {
            return render_identities(output, &rendered, &outputs);
        }
        // The kept rows as they were, with their computed values.
        let layout = layout(schema)?;
        let taken = vector.take(&arrow::array::UInt32Array::from(kept))?;
        let mut arrays = taken.record_batch().columns().to_vec();
        arrays[layout.value] = Arc::new(arrow::array::Float64Array::from(computed_values));
        return Batch::from_parts(
            output.clone(),
            arrays,
            vec![None; output.fields.len()],
            taken.num_rows(),
        );
    }
    let (kind, names, grouping) = match &binary.vector_match {
        None => (VectorMatchKind::Ignoring, &[][..], None),
        Some(m) => (m.kind.clone(), m.labels.as_slice(), m.grouping.as_ref()),
    };
    let signature_keeps = |name: &str| match kind {
        VectorMatchKind::On => names.iter().any(|kept| kept == name),
        VectorMatchKind::Ignoring => {
            name != "__name__" && !names.iter().any(|dropped| dropped == name)
        }
    };
    // The labels an output row keeps of its "many" side's row: a set
    // operator's rows keep theirs; a one-to-one match keeps the signature's
    // (less `__name__` when the name drops, `ignoring` keeps it otherwise);
    // a `group_left`/`group_right` match keeps all but a dropped name.
    let output_keeps = |name: &str| {
        if drops_name && name == "__name__" {
            return false;
        }
        match (&binary.kind, grouping, &kind) {
            (BinaryOpKind::Set(_), _, _) | (_, Some(_), _) => true,
            (_, None, VectorMatchKind::On) => names.iter().any(|kept| kept == name),
            (_, None, VectorMatchKind::Ignoring) => !names.iter().any(|dropped| dropped == name),
        }
    };
    let sides = [
        keyed_rows(
            batches[0],
            &operator.inputs[0],
            &signature_keeps,
            &output_keeps,
            &mut signatures,
            &mut outputs,
            workspace,
        )?,
        keyed_rows(
            batches[1],
            &operator.inputs[1],
            &signature_keeps,
            &output_keeps,
            &mut signatures,
            &mut outputs,
            workspace,
        )?,
    ];
    let lens = [sides[0].source_of_row.len(), sides[1].source_of_row.len()];
    let at = |side: usize, row: usize| {
        if output.time_index.is_some() && operator.inputs[side].time_index.is_some() {
            sides[side].times.map(|times| times.value(row))
        } else {
            None
        }
    };
    let mut result = Vec::new();
    if let BinaryOpKind::Set(set) = &binary.kind {
        // `and`/`unless` look up the right side; `or` adds unmatched right rows.
        let side = usize::from(*set != PromQLVectorSetOpKind::Or);
        let found: ahash::AHashSet<u32> = (0..lens[side])
            .map(|row| sides[side].signature(row))
            .collect();
        let and = *set == PromQLVectorSetOpKind::And;
        for row in 0..lens[0] {
            if *set == PromQLVectorSetOpKind::Or || found.contains(&sides[0].signature(row)) == and
            {
                workspace.grow(32)?;
                result.push((at(0, row), sides[0].output(row), sides[0].values.value(row)));
            }
        }
        if *set == PromQLVectorSetOpKind::Or {
            for row in 0..lens[1] {
                if !found.contains(&sides[1].signature(row)) {
                    workspace.grow(32)?;
                    result.push((at(1, row), sides[1].output(row), sides[1].values.value(row)));
                }
            }
        }
        work.checkpoint_rows(lens[0] + lens[1]).await?;
        return render_identities(output, &result, &outputs);
    }
    // Prometheus returns before matching when either side is empty.
    if lens[0] == 0 || lens[1] == 0 {
        return render_identities(output, &result, &outputs);
    }
    // `group_right` makes the left side the "one" side.
    let swapped = matches!(grouping, Some(g) if g.side == GroupSide::Right);
    let (one, many) = if swapped { (0, 1) } else { (1, 0) };
    let mut ones = ahash::AHashMap::<u32, (f64, usize)>::with_capacity(lens[one]);
    for row in 0..lens[one] {
        if ones
            .insert(
                sides[one].signature(row),
                (sides[one].values.value(row), row),
            )
            .is_some()
        {
            return Err(invalid(&format!(
                "found duplicate series for the match group on the {} hand-side of the operation",
                if swapped { "left" } else { "right" }
            )));
        }
    }
    work.checkpoint_rows(lens[one]).await?;
    // The signatures matched, and each (signature, output identity) made.
    let mut matched_signatures = ahash::AHashSet::<u32>::new();
    let mut matched = ahash::AHashSet::<(u32, u32)>::new();
    for row in 0..lens[many] {
        let key = sides[many].signature(row);
        let Some(&(one_value, one_index)) = ones.get(&key) else {
            continue;
        };
        let value = sides[many].values.value(row);
        let (l, r) = if swapped {
            (one_value, value)
        } else {
            (value, one_value)
        };
        let Some(computed) = apply(binary, l, r)? else {
            continue;
        };
        let metric = sides[many].output(row);
        if !matched_signatures.insert(key) && grouping.is_none() {
            return Err(invalid(
                "many-to-one matching must be explicit (group_left/group_right)",
            ));
        }
        if !matched.insert((key, metric)) {
            return Err(invalid(
                "multiple matches for labels: grouping labels must ensure unique matches",
            ));
        }
        // The output row takes its time from the left side's row.
        let time = if swapped {
            at(0, one_index)
        } else {
            at(0, row)
        };
        workspace.grow(32)?;
        result.push((time, metric, computed));
    }
    work.checkpoint_rows(lens[many]).await?;
    render_identities(output, &result, &outputs)
}

/// A PromQL binary operator on decoded label sets: each operand's
/// distinct label sets ([`label_sources`]) matched as `BTreeMap`s.
async fn series_binary_on_label_sets(
    operator: &Operator,
    binary: &BinaryOperator,
    scalars: [bool; 2],
    batches: [&Batch; 2],
    work: &mut Cooperative,
    workspace: &mut Workspace,
) -> Result<Batch, Error> {
    use planner_types::ir::operator::{GroupSide, PromQLVectorSetOpKind};
    let output = &operator.output;
    let drops_name = matches!(
        binary.kind,
        BinaryOpKind::Arithmetic(_) | BinaryOpKind::CompareBool(_)
    );
    if scalars == [true, true] {
        let value = apply(binary, scalar_value(batches[0])?, scalar_value(batches[1])?)?
            .ok_or_else(|| invalid("scalar comparison requires bool"))?;
        return Batch::from_parts(
            output.clone(),
            vec![Arc::new(arrow::array::Float64Array::from(vec![value]))],
            vec![None],
            1,
        );
    }
    if scalars[0] || scalars[1] {
        let (constant, vector, schema) = if scalars[0] {
            (scalar_value(batches[0])?, batches[1], &operator.inputs[1])
        } else {
            (scalar_value(batches[1])?, batches[0], &operator.inputs[0])
        };
        let rows = series_rows(vector, schema)?;
        let mut seen = std::collections::BTreeSet::new();
        // Kept rows and their values; with the name dropped, their sets.
        let (mut kept, mut computed_values, mut rendered) = (Vec::new(), Vec::new(), Vec::new());
        for row in 0..rows.len() {
            let value = rows.value(row);
            let (l, r) = if scalars[0] {
                (constant, value)
            } else {
                (value, constant)
            };
            let Some(mut computed) = apply(binary, l, r)? else {
                continue;
            };
            // A filter keeps the vector's value, even on the right.
            if matches!(binary.kind, BinaryOpKind::Compare(_)) {
                computed = value;
            }
            let mut set = rows.labels(row).clone();
            if drops_name {
                set.remove("__name__");
                rendered.push((rows.time(row), set.clone(), computed));
            }
            workspace.grow(label_bytes(&set) + 32)?;
            if !seen.insert(set) {
                return Err(invalid(
                    "vector cannot contain metrics with the same labelset",
                ));
            }
            kept.push(row as u32);
            computed_values.push(computed);
        }
        work.checkpoint_rows(rows.len()).await?;
        if drops_name {
            return render(output, &rendered);
        }
        // The kept rows as they were, with their computed values.
        let layout = layout(schema)?;
        let taken = vector.take(&arrow::array::UInt32Array::from(kept))?;
        let mut arrays = taken.record_batch().columns().to_vec();
        arrays[layout.value] = Arc::new(arrow::array::Float64Array::from(computed_values));
        return Batch::from_parts(
            output.clone(),
            arrays,
            vec![None; output.fields.len()],
            taken.num_rows(),
        );
    }
    let sides = [
        series_rows(batches[0], &operator.inputs[0])?,
        series_rows(batches[1], &operator.inputs[1])?,
    ];
    let (kind, names, grouping) = match &binary.vector_match {
        None => (VectorMatchKind::Ignoring, &[][..], None),
        Some(m) => (m.kind.clone(), m.labels.as_slice(), m.grouping.as_ref()),
    };
    // An output row from row `row` of side `side`: its time, a set, a value.
    let at = |side: usize, row: usize| {
        if output.time_index.is_some() && operator.inputs[side].time_index.is_some() {
            sides[side].time(row)
        } else {
            None
        }
    };
    let mut result = Vec::new();
    if let BinaryOpKind::Set(set) = &binary.kind {
        // `and`/`unless` look up the right side; `or` adds unmatched right rows.
        let side = usize::from(*set != PromQLVectorSetOpKind::Or);
        let lookup = &sides[side];
        let mut signatures = std::collections::BTreeSet::new();
        for row in 0..lookup.len() {
            let labels = signature(&kind, names, lookup.labels(row).clone());
            workspace.grow(label_bytes(&labels))?;
            signatures.insert(labels);
        }
        work.checkpoint_rows(lookup.len()).await?;
        let and = *set == PromQLVectorSetOpKind::And;
        for row in 0..sides[0].len() {
            let found = signatures.contains(&signature(&kind, names, sides[0].labels(row).clone()));
            if *set == PromQLVectorSetOpKind::Or || found == and {
                workspace.grow(label_bytes(sides[0].labels(row)) + 32)?;
                result.push((
                    at(0, row),
                    sides[0].labels(row).clone(),
                    sides[0].value(row),
                ));
            }
        }
        work.checkpoint_rows(sides[0].len()).await?;
        if *set == PromQLVectorSetOpKind::Or {
            for row in 0..sides[1].len() {
                let labels = sides[1].labels(row);
                if signatures.contains(&signature(&kind, names, labels.clone())) {
                    continue;
                }
                workspace.grow(label_bytes(labels) + 32)?;
                result.push((at(1, row), labels.clone(), sides[1].value(row)));
            }
            work.checkpoint_rows(sides[1].len()).await?;
        }
        return render(output, &result);
    }
    // Prometheus returns before matching when either side is empty.
    if sides[0].len() == 0 || sides[1].len() == 0 {
        return render(output, &result);
    }
    // `group_right` makes the left side the "one" side.
    let swapped = matches!(grouping, Some(g) if g.side == GroupSide::Right);
    let (one, many) = if swapped { (0, 1) } else { (1, 0) };
    let mut ones = BTreeMap::new();
    for row in 0..sides[one].len() {
        let labels = sides[one].labels(row).clone();
        let key = signature(&kind, names, labels.clone());
        workspace.grow(2 * label_bytes(&labels))?;
        if ones
            .insert(key, (labels, sides[one].value(row), row))
            .is_some()
        {
            return Err(invalid(&format!(
                "found duplicate series for the match group on the {} hand-side of the operation",
                if swapped { "left" } else { "right" }
            )));
        }
    }
    work.checkpoint_rows(sides[one].len()).await?;
    let mut matched = BTreeMap::<Labels, std::collections::BTreeSet<Labels>>::new();
    for row in 0..sides[many].len() {
        let labels = sides[many].labels(row).clone();
        let key = signature(&kind, names, labels.clone());
        let Some((one_labels, one_value, one_index)) = ones.get(&key) else {
            continue;
        };
        let value = sides[many].value(row);
        let (l, r) = if swapped {
            (*one_value, value)
        } else {
            (value, *one_value)
        };
        let Some(computed) = apply(binary, l, r)? else {
            continue;
        };
        let mut metric = labels;
        if matches!(binary.kind, BinaryOpKind::Arithmetic(_)) {
            metric.remove("__name__");
        }
        match grouping {
            None => match kind {
                VectorMatchKind::On => metric.retain(|k, _| names.contains(k)),
                VectorMatchKind::Ignoring => metric.retain(|k, _| !names.contains(k)),
            },
            // Included labels come from the "one" side.
            Some(g) => {
                for label in &g.labels {
                    match one_labels.get(label) {
                        Some(value) => metric.insert(label.clone(), value.clone()),
                        None => metric.remove(label),
                    };
                }
            }
        }
        if matches!(binary.kind, BinaryOpKind::CompareBool(_)) {
            metric.remove("__name__");
        }
        workspace.grow(label_bytes(&metric))?;
        let results = matched.entry(key).or_default();
        if grouping.is_none() && !results.is_empty() {
            return Err(invalid(
                "many-to-one matching must be explicit (group_left/group_right)",
            ));
        }
        if !results.insert(metric.clone()) {
            return Err(invalid(
                "multiple matches for labels: grouping labels must ensure unique matches",
            ));
        }
        // The output row takes its time from the left side's row.
        let time = if swapped {
            at(0, *one_index)
        } else {
            at(0, row)
        };
        workspace.grow(label_bytes(&metric) + 32)?;
        result.push((time, metric, computed));
    }
    work.checkpoint_rows(sides[many].len()).await?;
    render(output, &result)
}

/// `SeriesLabels` over column batches: each distinct label set (a series
/// identity, or a tuple of label columns) is rewritten once per batch, and
/// its new identity and label values are dictionary entries shared by its
/// rows. Other columns are shared, not copied.
async fn rewrite_label_sets(
    mut input: Input<'_, Batch>,
    operator: &Operator,
    kind: &VectorMatchKind,
    names: &[String],
    unique: bool,
    context: RunContext,
) -> Result<Batch, Error> {
    use arrow::array::{DictionaryArray, StringArray, UInt32Array};
    use arrow::datatypes::UInt32Type;
    let output = operator.output.clone();
    let layout = layout(&operator.inputs[0])?;
    let mut work = Cooperative::new(&context);
    let mut workspace = Workspace::new(&context)?;
    // Each distinct label set seen, numbered, and each (time, label set)
    // a row of the vector has had.
    let mut label_set_ids = ahash::AHashMap::<String, u32>::new();
    let mut seen = ahash::AHashSet::<(Option<i64>, u32)>::new();
    let mut batches = Vec::new();
    while let Some(batch) = input.next().await {
        let batch = batch?;
        let rows = batch.num_rows();
        // Each row's distinct label source and the number of sources;
        // each source's rewritten identity text (the identity column's text
        // and the key a repeated label set is found by, built without an
        // identity column only for that key); without an identity, its
        // label set.
        let (source_of_row, sources, identities, sets) = match layout.identity {
            // Each distinct identity is rewritten as text; label columns
            // read the rewritten identity.
            Some(identity) => {
                let (source_of_row, identities) =
                    rewritten_identities(&batch, identity, kind, names)?;
                (source_of_row, identities.len(), identities, Vec::new())
            }
            None => {
                let (source_of_row, sets) = label_sources(&batch, &layout, &output)?;
                let sets: Vec<Labels> = sets
                    .into_iter()
                    .map(|labels| signature(kind, names, labels))
                    .collect();
                let identities = match unique {
                    true => sets
                        .iter()
                        .map(encode_series_identity)
                        .collect::<Result<Vec<_>, Error>>()?,
                    false => Vec::new(),
                };
                (source_of_row, sets.len(), identities, sets)
            }
        };
        work.checkpoint_rows(rows).await?;
        // A text column whose row `i` reads `text(source_of_row[i])`.
        let text_column = |text: &dyn Fn(usize) -> Result<String, Error>| -> Result<arrow::array::ArrayRef, Error> {
            let mut codes = ahash::AHashMap::<String, u32>::new();
            let mut values: Vec<String> = Vec::new();
            let code_of_source = (0..sources)
                .map(|source| {
                    let text = text(source)?;
                    let next = values.len() as u32;
                    Ok(*codes.entry(text.clone()).or_insert_with(|| {
                        values.push(text);
                        next
                    }))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            let keys = UInt32Array::from_iter_values(source_of_row.iter().map(|&s| code_of_source[s as usize]));
            Ok(Arc::new(
                DictionaryArray::<UInt32Type>::try_new(keys, Arc::new(StringArray::from(values)))
                    .map_err(|e| invalid(&e.to_string()))?,
            ))
        };
        let mut arrays = batch.record_batch().columns().to_vec();
        if let Some(identity) = layout.identity {
            arrays[identity] = text_column(&|source| Ok(identities[source].clone()))?;
        }
        // Label columns read each rewritten identity's labels, parsed once
        // per source rather than scanned once per label.
        let pairs = match (layout.identity, layout.labels.is_empty()) {
            (Some(_), false) => identities
                .iter()
                .map(|identity| series_identity_pairs(identity))
                .collect::<Result<Vec<_>, _>>()?,
            _ => Vec::new(),
        };
        for &column in &layout.labels {
            let name = &output.fields[column].name;
            arrays[column] = text_column(&|source| match layout.identity {
                Some(_) => Ok(label_value(&pairs[source], name)),
                None => Ok(sets[source].get(name).cloned().unwrap_or_default()),
            })?;
        }
        let states = (0..arrays.len())
            .map(|column| batch.state_column(column).cloned())
            .collect();
        let rewritten = Batch::from_parts(output.clone(), arrays, states, rows)?;
        workspace.grow(rewritten.memory_bytes())?;
        // Matching and grouping sides may repeat a label set; their
        // consumers decide whether that is an error.
        if unique {
            let ids = identities
                .iter()
                .map(|key| match label_set_ids.get(key) {
                    Some(&id) => id,
                    None => {
                        let id = label_set_ids.len() as u32;
                        label_set_ids.insert(key.clone(), id);
                        id
                    }
                })
                .collect::<Vec<_>>();
            let times = output.time_index.map(|index| {
                timestamp_array(rewritten.column(index))
                    .expect("series timestamps are timestamps")
                    .clone()
            });
            for (row, &source) in source_of_row.iter().enumerate() {
                let time = times.as_ref().map(|times| times.value(row));
                workspace.grow(64 + identities[source as usize].len())?;
                if !seen.insert((time, ids[source as usize])) {
                    return Err(invalid(
                        "vector cannot contain metrics with the same labelset",
                    ));
                }
            }
            work.checkpoint_rows(rows).await?;
        }
        batches.push(rewritten);
    }
    if batches.len() == 1 {
        return Ok(batches.remove(0));
    }
    // The one output batch is a copy of the rewritten batches.
    let joined = concat(&output, batches)?;
    workspace.grow(joined.memory_bytes())?;
    Ok(joined)
}

/// One batch of `batches` (all of `schema`, plain columns only), for an
/// operator that emits one batch.
fn concat(schema: &SchemaRef, batches: Vec<Batch>) -> Result<Batch, Error> {
    if batches.is_empty() {
        return Batch::try_new(schema.clone(), vec![]);
    }
    let rows = batches.iter().map(Batch::num_rows).sum();
    let columns = (0..schema.fields.len())
        .map(|column| {
            let arrays = batches
                .iter()
                .map(|batch| batch.column(column).as_ref())
                .collect::<Vec<_>>();
            arrow::compute::concat(&arrays).map_err(|e| invalid(&e.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Batch::from_parts(
        schema.clone(),
        columns,
        vec![None; schema.fields.len()],
        rows,
    )
}

#[cfg(test)]
mod columnar_tests {
    use super::*;
    use crate::plan::PhysicalDAG;
    use crate::runtime::{Limits, Scope};
    use planner_types::ir::schema::Field;
    use planner_types::stages::Lifetime;

    /// The row-at-a-time rewrite this operator ran before (the reference).
    fn reference(
        input: &SchemaRef,
        kind: &VectorMatchKind,
        names: &[String],
        unique: bool,
        rows: Vec<Vec<Value>>,
    ) -> Result<Vec<Vec<Value>>, Error> {
        let layout = layout(input)?;
        let mut seen = std::collections::BTreeSet::new();
        let mut result = Vec::new();
        for mut row in rows {
            let set = signature(kind, names, layout.read(input, &row)?);
            layout.write(input, &mut row, &set)?;
            if unique {
                let time = input.time_index.map(|index| match row[index] {
                    Value::Timestamp(time) => time,
                    _ => unreachable!(),
                });
                if !seen.insert((time, set)) {
                    return Err(invalid(
                        "vector cannot contain metrics with the same labelset",
                    ));
                }
            }
            result.push(row);
        }
        Ok(result)
    }

    fn field(name: &str, dtype: DataType, nullable: bool) -> Field {
        Field {
            name: name.into(),
            dtype: SummaryFamilyType::Plain(dtype),
            nullable,
        }
    }

    // Rewriting label sets column by column equals the row rewrite, for
    // series identities and for label columns, `on` and `ignoring`, over
    // several batches; a repeated label set in a vector is the same error.
    #[test]
    fn label_sets_rewrite_as_rows_did() {
        let text = |s: &str| Value::Utf8(s.into());
        let identity = |name: &str, job: &str, instance: &str| {
            let labels = Labels::from([
                ("__name__".to_string(), name.to_string()),
                ("job".to_string(), job.to_string()),
                ("instance".to_string(), instance.to_string()),
            ]);
            text(&serde_json::to_string(&labels).unwrap())
        };
        let with_identity = Arc::new(Schema {
            fields: vec![
                field("ts", DataType::Timestamp, false),
                field("value", DataType::Float64, false),
                field(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                field("job", DataType::Utf8, true),
            ],
            time_index: Some(0),
            unique_keys: vec![],
            closed: false,
        });
        let identity_rows = |metric: &str| {
            (0..12)
                .map(|i| {
                    vec![
                        Value::Timestamp(i / 4),
                        Value::Float64(i as f64),
                        identity(
                            metric,
                            ["api", "web", ""][i as usize % 3],
                            &format!("h{}", i % 2),
                        ),
                        if i % 5 == 0 { Value::Null } else { text("x") },
                    ]
                })
                .collect::<Vec<_>>()
        };
        let labels_only = Arc::new(Schema {
            fields: vec![
                field("value", DataType::Float64, false),
                field("job", DataType::Utf8, true),
                field("__name__", DataType::Utf8, false),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let label_rows = (0..9)
            .map(|i| {
                vec![
                    Value::Float64(i as f64),
                    if i % 4 == 0 {
                        Value::Null
                    } else {
                        text(["api", "", "web"][i % 3])
                    },
                    text(["m", "n"][i % 2]),
                ]
            })
            .collect::<Vec<_>>();
        // Two metrics of the same series: equal once the name is dropped.
        let two_metrics = [identity_rows("up"), identity_rows("down")].concat();
        let mut errors = 0;
        for (schema, rows) in [
            (with_identity.clone(), identity_rows("up")),
            (with_identity.clone(), two_metrics),
            (labels_only.clone(), label_rows),
        ] {
            for (kind, names, unique) in [
                (VectorMatchKind::Ignoring, vec![], true),
                (
                    VectorMatchKind::Ignoring,
                    vec!["instance".to_string()],
                    false,
                ),
                (VectorMatchKind::On, vec!["job".to_string()], false),
                (VectorMatchKind::On, vec!["job".to_string()], true),
            ] {
                let mut operator =
                    Operator::series_labels(schema.clone(), kind.clone(), names.clone()).unwrap();
                if let Kind::SeriesLabels { unique: slot, .. } = &mut operator.kind {
                    *slot = unique;
                }
                let expected = reference(&schema, &kind, &names, unique, rows.clone());
                let (first, second) = rows.split_at(rows.len() / 2);
                let mut dag = PhysicalDAG::default();
                dag.add(
                    0,
                    vec![],
                    Operator::source(
                        schema.clone(),
                        vec![
                            Batch::try_new(schema.clone(), first.to_vec()).unwrap(),
                            Batch::try_new(schema.clone(), second.to_vec()).unwrap(),
                        ],
                    )
                    .unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                dag.add(1, vec![0], operator, Lifetime::None).unwrap();
                let context = RunContext::new(
                    Scope::Query {
                        evaluation_time_ms: 0,
                    },
                    Limits::default(),
                )
                .unwrap();
                let actual = futures::executor::block_on(async {
                    let mut output = dag.execute(&[1], context).unwrap().remove(0);
                    let mut rows = Vec::new();
                    while let Some(batch) = output.next().await {
                        rows.extend(batch?.to_rows().iter().cloned());
                    }
                    Ok::<_, Error>(rows)
                });
                let case = format!(
                    "{:?} {kind:?} {names:?} unique {unique}",
                    schema.fields.len()
                );
                match (expected, actual) {
                    (Ok(e), Ok(a)) => assert_eq!(format!("{e:?}"), format!("{a:?}"), "{case}"),
                    (Err(_), Err(a)) => {
                        errors += 1;
                        assert!(a.to_string().contains("same labelset"), "{case}: {a}")
                    }
                    (e, a) => panic!("{case}: reference {e:?}, columnar {a:?}"),
                }
            }
        }
        assert!(errors > 0, "the repeated-label-set error is exercised");
    }

    /// A series identity is read through the series identity codec: the
    /// canonical text `{"__name__":"m","job":"a"}` reads as its labels, and
    /// the same labels in another order, which the executor never writes,
    /// are refused.
    #[test]
    fn label_sources_read_only_canonical_series_identities() {
        let schema = Arc::new(Schema {
            fields: vec![
                field("value", DataType::Float64, false),
                field(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let layout = layout(&schema).unwrap();
        let read = |identity: &str| {
            let batch = Batch::try_new(
                schema.clone(),
                vec![vec![Value::Float64(1.0), Value::Utf8(identity.into())]],
            )
            .unwrap();
            label_sources(&batch, &layout, &schema)
        };
        let (source_of_row, sets) = read(r#"{"__name__":"m","job":"a"}"#).unwrap();
        assert_eq!(source_of_row, vec![0]);
        assert_eq!(
            sets,
            vec![Labels::from([
                ("__name__".to_string(), "m".to_string()),
                ("job".to_string(), "a".to_string()),
            ])]
        );
        let error = read(r#"{"job":"a","__name__":"m"}"#).unwrap_err();
        assert!(
            error.to_string().contains("not canonically encoded"),
            "{error}"
        );
    }

    /// `count without (instance) (m)` outputs `[identity, count: Int64]`: a
    /// label rewrite carries the Int64 count as it is, while an operator
    /// that computes on the value (`* on() ...`, `histogram_quantile`)
    /// requires a Float64 sample.
    #[test]
    fn a_label_rewrite_carries_an_int64_count_and_a_computation_refuses_it() {
        let counted = Arc::new(Schema {
            fields: vec![
                field(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                field("count", DataType::Int64, false),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        Operator::series_without_name(counted.clone()).unwrap();
        Operator::series_labels(counted.clone(), VectorMatchKind::On, vec!["job".into()]).unwrap();
        let multiply = BinaryOperator {
            kind: BinaryOpKind::Arithmetic(planner_types::ir::scalar::ArithmeticOpKind::Mul),
            vector_match: None,
            checked_relative_division: false,
            checked_finite_division: false,
        };
        let Err(error) =
            Operator::series_binary(counted.clone(), counted, multiply, [false, false])
        else {
            panic!("a binary operator over an Int64 count is refused");
        };
        assert!(error.to_string().contains("must be Float64"), "{error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use planner_types::ir::schema::Field;

    /// Over identities with empty values, escaped names and repeated
    /// series, rewriting each identity as text gives each row the identity
    /// (and label values) decoding, matching and encoding gives, for `on`
    /// and `ignoring`.
    #[test]
    fn identities_rewritten_as_text_equal_decoded_rewrites() {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        ));
        let label_sets: [&[(&str, &str)]; 5] = [
            &[("__name__", "m"), ("job", "a"), ("instance", "1")],
            &[("__name__", "m"), ("job", ""), ("instance", "2")],
            &[("__name__", "m"), ("j\"ob", "q\\uote"), ("zone", "z")],
            &[("job", "b"), ("tab\t", "x")],
            &[],
        ];
        let rows = (0..20)
            .map(|row| {
                let labels: BTreeMap<String, String> = label_sets[row % label_sets.len()]
                    .iter()
                    .map(|(n, v)| (n.to_string(), v.to_string()))
                    .collect();
                vec![
                    Value::Timestamp(row as i64),
                    Value::Utf8(encode_series_identity(&labels).unwrap().into()),
                    Value::Float64(row as f64),
                ]
            })
            .collect();
        let batch = Batch::try_new(schema.clone(), rows).unwrap();
        let layout = layout(&schema).unwrap();
        for kind in [VectorMatchKind::On, VectorMatchKind::Ignoring] {
            for names in [
                vec![],
                vec!["job".to_string()],
                vec!["j\"ob".into(), "zone".into()],
            ] {
                let (rows_text, texts) = rewritten_identities(&batch, 1, &kind, &names).unwrap();
                let (rows_decoded, sets) = label_sources(&batch, &layout, &schema).unwrap();
                let decoded: Vec<String> = rows_decoded
                    .iter()
                    .map(|&s| {
                        let set = signature(&kind, &names, sets[s as usize].clone());
                        encode_series_identity(&set).unwrap()
                    })
                    .collect();
                let text: Vec<String> = rows_text
                    .iter()
                    .map(|&s| texts[s as usize].clone())
                    .collect();
                assert_eq!(text, decoded, "{kind:?} {names:?}");
                // A label column reads the rewritten identity's value.
                for (row, &source) in rows_decoded.iter().enumerate() {
                    let set = signature(&kind, &names, sets[source as usize].clone());
                    for name in ["job", "j\"ob", "zone", "instance", "absent"] {
                        assert_eq!(
                            label_value(&series_identity_pairs(&text[row]).unwrap(), name),
                            set.get(name).cloned().unwrap_or_default(),
                            "{kind:?} {names:?} {name}"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod wide_vector_tests {
    //! Wide vectors: 10,000 series of 15 labels each (identities of ~400
    //! bytes), as a deployment's views hold them.
    use super::*;
    use crate::runtime::{Limits, Scope};
    use planner_types::ir::operator::VectorMatch;
    use planner_types::ir::schema::Field;

    /// Label names of the wide series, `__name__` first.
    const LABELS: [&str; 15] = [
        "__name__",
        "a_zone",
        "b_rack",
        "c_team",
        "d_group",
        "e_image",
        "f_owner",
        "g_env",
        "h_owner",
        "i_project",
        "j_app",
        "k_cost",
        "l_pod",
        "instance",
        "job",
    ];

    fn context() -> RunContext {
        RunContext::new(
            Scope::Query {
                evaluation_time_ms: 0,
            },
            Limits::default(),
        )
        .unwrap()
    }

    fn vector_schema(label_columns: &[&str]) -> SchemaRef {
        let mut fields = vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ];
        fields.extend(
            label_columns
                .iter()
                .map(|name| Field::plain(*name, DataType::Utf8, true)),
        );
        Arc::new(Schema::with_time_index(fields, 0, vec![]))
    }

    /// Series `0..series` of `metric`, value `value(series)`; label `k` of
    /// series `i` is `"value-{i * (k + 3) % 997}"`, and `instance` makes
    /// each series unique.
    fn wide_vector(metric: &str, series: usize, value: impl Fn(usize) -> f64) -> Batch {
        let schema = vector_schema(&[]);
        let rows = (0..series)
            .map(|i| {
                let labels: Labels = LABELS
                    .iter()
                    .enumerate()
                    .map(|(k, name)| {
                        let value = match *name {
                            "__name__" => metric.to_string(),
                            "instance" => format!("host-{i:05}.c1:9100"),
                            "job" => "node".to_string(),
                            _ => format!("{name}-value-{:04}", i * (k + 3) % 997),
                        };
                        (name.to_string(), value)
                    })
                    .collect();
                vec![
                    Value::Timestamp(0),
                    Value::Utf8(encode_series_identity(&labels).unwrap().into()),
                    Value::Float64(value(i)),
                ]
            })
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    fn binary_operator(kind: BinaryOpKind, vector_match: Option<VectorMatch>) -> BinaryOperator {
        BinaryOperator {
            kind,
            vector_match,
            checked_relative_division: false,
            checked_finite_division: false,
        }
    }

    fn run_binary(
        binary: &BinaryOperator,
        scalars: [bool; 2],
        left: &Batch,
        right: &Batch,
    ) -> Result<Batch, Error> {
        let operator = Operator::series_binary(
            left.schema().clone(),
            right.schema().clone(),
            binary.clone(),
            scalars,
        )?;
        let context = context();
        let mut work = Cooperative::new(&context);
        let mut workspace = Workspace::new(&context)?;
        futures::executor::block_on(series_binary(
            &operator,
            binary,
            scalars,
            [left, right],
            &mut work,
            &mut workspace,
        ))
    }

    fn scalar(value: f64) -> Batch {
        let schema = Arc::new(Schema {
            fields: vec![Field::plain("value", DataType::Float64, false)],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        Batch::try_new(schema, vec![vec![Value::Float64(value)]]).unwrap()
    }

    fn on(names: &[&str]) -> Option<VectorMatch> {
        Some(VectorMatch {
            kind: VectorMatchKind::On,
            labels: names.iter().map(|name| name.to_string()).collect(),
            grouping: None,
        })
    }

    /// A vector of `rows` series drawn from a pool of label sets with empty
    /// values, escaped names and missing labels (so some series repeat, and
    /// some match nothing on the other side), with label columns `job` and
    /// `zone` beside the identity.
    fn mixed_vector(metric: &str, rows: usize, seed: u64) -> Batch {
        let pool: [&[(&str, &str)]; 7] = [
            &[("job", "a"), ("instance", "1"), ("zone", "z1")],
            &[("job", "a"), ("instance", "2"), ("zone", "")],
            &[("job", "b"), ("instance", "1")],
            &[("job", "b"), ("instance", "3"), ("j\"ob", "q\\uote")],
            &[("job", "c"), ("instance", "1"), ("zone", "z2")],
            &[("instance", "4")],
            &[
                ("job", "a"),
                ("instance", "5"),
                ("zone", "z1"),
                ("tab\t", "x"),
            ],
        ];
        let schema = vector_schema(&["job", "zone"]);
        let mut state = seed;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        let rows = (0..rows)
            .map(|row| {
                let mut labels: Labels = pool[next() % pool.len()]
                    .iter()
                    .map(|(n, v)| (n.to_string(), v.to_string()))
                    .collect();
                labels.insert("__name__".into(), metric.into());
                let text =
                    |name: &str| Value::Utf8(labels.get(name).cloned().unwrap_or_default().into());
                vec![
                    Value::Timestamp(row as i64 % 2),
                    Value::Utf8(encode_series_identity(&labels).unwrap().into()),
                    Value::Float64((next() % 5) as f64),
                    text("job"),
                    text("zone"),
                ]
            })
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    // Matching on identity ids answers exactly what matching decoded label
    // sets answers (rows, identity texts, label columns, values), and fails
    // with the same error, for arithmetic, `bool` and filtering comparisons
    // and set operators, default, `on` and `ignoring` matching,
    // `group_left`/`group_right` without labels, and a scalar on either side.
    #[test]
    fn identity_ids_match_as_label_sets_do() {
        use planner_types::ir::operator::{GroupSide, PromQLVectorSetOpKind, VectorGrouping};
        use planner_types::ir::scalar::{ArithmeticOpKind, CompareOpKind};
        let kinds = [
            BinaryOpKind::Arithmetic(ArithmeticOpKind::Add),
            BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
            BinaryOpKind::CompareBool(CompareOpKind::Gt),
            BinaryOpKind::Compare(CompareOpKind::Ge),
            BinaryOpKind::Set(PromQLVectorSetOpKind::And),
            BinaryOpKind::Set(PromQLVectorSetOpKind::Or),
            BinaryOpKind::Set(PromQLVectorSetOpKind::Unless),
        ];
        let matching = |kind: VectorMatchKind, names: &[&str], grouping: Option<GroupSide>| {
            Some(VectorMatch {
                kind,
                labels: names.iter().map(|name| name.to_string()).collect(),
                grouping: grouping.map(|side| VectorGrouping {
                    side,
                    labels: vec![],
                }),
            })
        };
        let matches = [
            None,
            matching(VectorMatchKind::On, &["job"], None),
            matching(VectorMatchKind::On, &["job", "zone"], None),
            matching(VectorMatchKind::On, &["__name__", "instance"], None),
            matching(VectorMatchKind::Ignoring, &["instance"], None),
            matching(VectorMatchKind::Ignoring, &["zone", "j\"ob"], None),
            matching(VectorMatchKind::On, &[], None),
            matching(VectorMatchKind::Ignoring, &[], None),
            matching(VectorMatchKind::On, &["job"], Some(GroupSide::Left)),
            matching(
                VectorMatchKind::Ignoring,
                &["instance"],
                Some(GroupSide::Right),
            ),
        ];
        let (mut answered, mut failed) = (0, 0);
        // Six random pairs, then an empty side and a one-row side.
        let sizes = (0..6u64).map(|seed| (seed, 6 + seed as usize, 5)).chain([
            (6, 0, 5),
            (7, 5, 0),
            (8, 1, 5),
            (9, 5, 1),
        ]);
        for (seed, left_rows, right_rows) in sizes {
            let left = mixed_vector("m", left_rows, seed);
            let right = mixed_vector("n", right_rows, seed + 100);
            let constant = scalar(2.0);
            for kind in &kinds {
                for vector_match in &matches {
                    let set = matches!(kind, BinaryOpKind::Set(_));
                    if set && vector_match.as_ref().is_some_and(|m| m.grouping.is_some()) {
                        continue;
                    }
                    let binary = binary_operator(kind.clone(), vector_match.clone());
                    let mut cases = vec![([false, false], &left, &right)];
                    if !set && vector_match.is_none() {
                        cases.push(([false, true], &left, &constant));
                        cases.push(([true, false], &constant, &right));
                    }
                    for (scalars, lhs, rhs) in cases {
                        let operator = Operator::series_binary(
                            lhs.schema().clone(),
                            rhs.schema().clone(),
                            binary.clone(),
                            scalars,
                        )
                        .unwrap();
                        let run = |ids: bool| {
                            let context = context();
                            let mut work = Cooperative::new(&context);
                            let mut workspace = Workspace::new(&context).unwrap();
                            futures::executor::block_on(async {
                                match ids {
                                    true => {
                                        series_binary_on_identities(
                                            &operator,
                                            &binary,
                                            scalars,
                                            [lhs, rhs],
                                            &mut work,
                                            &mut workspace,
                                        )
                                        .await
                                    }
                                    false => {
                                        series_binary_on_label_sets(
                                            &operator,
                                            &binary,
                                            scalars,
                                            [lhs, rhs],
                                            &mut work,
                                            &mut workspace,
                                        )
                                        .await
                                    }
                                }
                            })
                            .map(|batch| format!("{:?}", batch.to_rows()))
                        };
                        let case = format!("seed {seed} {kind:?} {vector_match:?} {scalars:?}");
                        match (run(false), run(true)) {
                            (Ok(expected), Ok(actual)) => {
                                answered += 1;
                                assert_eq!(actual, expected, "{case}")
                            }
                            (Err(expected), Err(actual)) => {
                                failed += 1;
                                assert_eq!(actual.to_string(), expected.to_string(), "{case}")
                            }
                            (expected, actual) => {
                                panic!("{case}: label sets {expected:?}, ids {actual:?}")
                            }
                        }
                    }
                }
            }
        }
        assert!(
            answered > 50 && failed > 10,
            "{answered} answered, {failed} failed"
        );
    }

    // A `group_left(job)` copies a label from the "one" side: `series_binary`
    // runs it on label sets, and answers as that path does.
    #[test]
    fn copied_group_labels_take_the_label_set_path() {
        use planner_types::ir::operator::{GroupSide, VectorGrouping};
        use planner_types::ir::scalar::ArithmeticOpKind;
        let (left, right) = (mixed_vector("m", 8, 3), mixed_vector("n", 5, 103));
        let binary = binary_operator(
            BinaryOpKind::Arithmetic(ArithmeticOpKind::Mul),
            Some(VectorMatch {
                kind: VectorMatchKind::On,
                labels: vec!["instance".into()],
                grouping: Some(VectorGrouping {
                    side: GroupSide::Left,
                    labels: vec!["job".into()],
                }),
            }),
        );
        let operator = Operator::series_binary(
            left.schema().clone(),
            right.schema().clone(),
            binary.clone(),
            [false, false],
        )
        .unwrap();
        let context = context();
        let mut work = Cooperative::new(&context);
        let mut workspace = Workspace::new(&context).unwrap();
        let rows = |batch: Result<Batch, Error>| {
            batch
                .map(|batch| format!("{:?}", batch.to_rows()))
                .map_err(|e| e.to_string())
        };
        let dispatched = rows(run_binary(&binary, [false, false], &left, &right));
        let label_sets = rows(futures::executor::block_on(series_binary_on_label_sets(
            &operator,
            &binary,
            [false, false],
            [&left, &right],
            &mut work,
            &mut workspace,
        )));
        assert_eq!(dispatched, label_sets);
    }

    /// Milliseconds per run of `run`, the best of `repeats`.
    fn best_ms(repeats: usize, mut run: impl FnMut()) -> f64 {
        (0..repeats)
            .map(|_| {
                let start = std::time::Instant::now();
                run();
                start.elapsed().as_secs_f64() * 1e3
            })
            .fold(f64::INFINITY, f64::min)
    }

    // Timings of the wide shapes, for the PR bodies:
    // `cargo test --release -p asap-executor --lib wide_vector_timings -- --ignored --nocapture`.
    #[test]
    #[ignore = "a timing, run by hand in release"]
    fn wide_vector_timings() {
        let series = 10_000;
        let left = wide_vector("a", series, |i| i as f64 + 1.0);
        let right = wide_vector("b", series, |i| (i % 7) as f64 + 1.0);
        let divide = BinaryOpKind::Arithmetic(planner_types::ir::scalar::ArithmeticOpKind::Div);
        let thirteen: Vec<&str> = LABELS[1..14].to_vec();
        for (name, binary, scalars, rhs) in [
            (
                "a / on(13 labels) b",
                binary_operator(divide.clone(), on(&thirteen)),
                [false, false],
                &right,
            ),
            (
                "a / b",
                binary_operator(divide.clone(), None),
                [false, false],
                &right,
            ),
            (
                "a > bool 0",
                binary_operator(
                    BinaryOpKind::CompareBool(planner_types::ir::scalar::CompareOpKind::Gt),
                    None,
                ),
                [false, true],
                &scalar(0.0),
            ),
        ] {
            let ms = best_ms(5, || {
                run_binary(&binary, scalars, &left, rhs).unwrap();
            });
            println!("{series} series: {name}: {ms:.1} ms");
        }
        // Dropping the name, and `by (13 labels)` into 13 label columns.
        let schema = left.schema().clone();
        for (name, kind, names, label_columns) in [
            ("drop __name__", VectorMatchKind::Ignoring, vec![], vec![]),
            (
                "on(13 labels) into 13 label columns",
                VectorMatchKind::On,
                thirteen.iter().map(|n| n.to_string()).collect(),
                thirteen.clone(),
            ),
        ] {
            let mut input = schema.clone();
            let mut batch = left.clone();
            if !label_columns.is_empty() {
                input = vector_schema(&label_columns);
                let rows = left
                    .to_rows()
                    .into_iter()
                    .map(|mut row| {
                        row.extend(label_columns.iter().map(|_| Value::Utf8("".into())));
                        row
                    })
                    .collect();
                batch = Batch::try_new(input.clone(), rows).unwrap();
            }
            let operator = match names.is_empty() {
                true => Operator::series_without_name(input.clone()).unwrap(),
                false => Operator::series_labels(input.clone(), kind, names).unwrap(),
            };
            let ms = best_ms(5, || {
                let mut dag = crate::plan::PhysicalDAG::default();
                dag.add(
                    0,
                    vec![],
                    Operator::source(input.clone(), vec![batch.clone()]).unwrap(),
                    planner_types::stages::Lifetime::None,
                )
                .unwrap();
                dag.add(
                    1,
                    vec![0],
                    operator.clone(),
                    planner_types::stages::Lifetime::None,
                )
                .unwrap();
                futures::executor::block_on(async {
                    let mut output = dag.execute(&[1], context()).unwrap().remove(0);
                    while let Some(batch) = output.next().await {
                        batch.unwrap();
                    }
                });
            });
            println!("{series} series: {name}: {ms:.1} ms");
        }
        // A merge's grouping: 60 windows of the series, one shared dictionary.
        let windows: Vec<Batch> = (0..60).map(|_| left.clone()).collect();
        let ms = best_ms(5, || {
            let mut table = super::super::group_table::GroupTable::new(vec![1]);
            for window in &windows {
                table.group_ids(window).unwrap();
            }
        });
        println!("{series} series x 60 windows, one dictionary: grouping {ms:.1} ms");
    }
}
