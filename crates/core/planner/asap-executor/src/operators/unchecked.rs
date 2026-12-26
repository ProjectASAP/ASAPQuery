//! Deserialized operators are validated before use, whatever the encoding.
use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UncheckedOperator {
    kind: Kind,
    inputs: Vec<SchemaRef>,
    output: SchemaRef,
}
impl TryFrom<UncheckedOperator> for Operator {
    type Error = Error;
    fn try_from(unchecked: UncheckedOperator) -> Result<Self, Error> {
        let expected_kind =
            serde_json::to_value(&unchecked.kind).map_err(|error| invalid(&error.to_string()))?;
        let UncheckedOperator {
            kind,
            inputs,
            output,
        } = unchecked;
        for schema in inputs.iter().chain(std::iter::once(&output)) {
            crate::summaries::capability::validate_schema(schema)?;
        }
        let input = |index| {
            inputs
                .get(index)
                .cloned()
                .ok_or_else(|| invalid("missing operator input"))
        };
        let op = match kind {
            Kind::Source(_) => return Err(invalid("physical plans cannot serialize live sources")),
            Kind::EvaluationTime => Operator::evaluation_time(),
            Kind::Constant { value, dtype } => Operator::scalar(value, dtype)?,
            Kind::ScopeTimestamp {
                columns,
                stamped_later_by_ms,
            } => {
                // The time column copies an input column when stamped with
                // its rows' window ends.
                let window_end = output.time_index.and_then(|time| *columns.get(time)?);
                Operator::window_end_timestamp(input(0)?, output.clone(), window_end)?
                    .stamped_later_by(stamped_later_by_ms)?
            }
            Kind::Union => Operator::union(input(0)?, inputs.len())?,
            Kind::CurrentSeries {
                identity,
                coordinate,
                value,
                lookback_ms,
            } => Operator::current_series(input(0)?, identity, coordinate, value, lookback_ms)?,
            Kind::VectorToScalar { column } => Operator::vector_to_scalar(input(0)?, column)?,
            Kind::Absent { labels } => Operator::absent(input(0)?, labels, output.clone())?,
            Kind::VectorBinary {
                operator,
                return_bool,
            } => Operator::vector_binary(input(0)?, input(1)?, operator, return_bool)?,
            Kind::AlignedBinary {
                keys,
                values,
                operator,
            } => Operator::aligned_binary(input(0)?, input(1)?, keys, values, operator)?,
            Kind::RangeWindow { intent } => Operator::range_window(*intent)?,
            Kind::HistogramQuantile => Operator::histogram_quantile(),
            Kind::SeriesWindow {
                function,
                range_ms,
                offset_ms,
                at_ms,
                steps,
                range_at,
                steps_range_at,
                ..
            } => Operator::series_window(
                input(0)?,
                function.map(|f| *f),
                range_ms,
                offset_ms,
                at_ms,
                steps,
            )?
            .with_series_range_bounds(range_at, steps_range_at)?,
            // The rebuilt kind must equal the serialized one, which rejects
            // a unique rewrite with other matching labels.
            Kind::SeriesLabels { unique: true, .. } => Operator::series_without_name(input(0)?)?,
            Kind::SeriesLabels { kind, labels, .. } => {
                Operator::series_labels(input(0)?, kind, labels)?
            }
            Kind::SeriesBinary { operator, scalars } => {
                Operator::series_binary(input(0)?, input(1)?, operator, scalars)?
            }
            Kind::SeriesRelabel { destination, value } => {
                Operator::series_relabel(input(0)?, output.clone(), destination, value)?
            }
            Kind::SeriesSample { groups, kind } => {
                Operator::series_sample(input(0)?, groups, kind)?
            }
            Kind::SetOperation { kind, all } => {
                Operator::set_operation(input(0)?, input(1)?, kind, all)?
            }
            Kind::SqlWindow(spec) => Operator::sql_window(
                input(0)?,
                *spec,
                &output
                    .fields
                    .last()
                    .ok_or_else(|| invalid("window output"))?
                    .name,
            )?,
            Kind::BindScalarRef { read, .. } => Operator::bind_scalar_ref(
                input(0)?,
                input(1)?,
                read,
                &output
                    .fields
                    .last()
                    .ok_or_else(|| invalid("bound output"))?
                    .name,
            )?,
            Kind::SeriesHistogramQuantile { quantile, le } => {
                Operator::series_histogram_quantile(input(0)?, f64::from_bits(quantile), le)?
            }
            Kind::Project(expressions) => {
                if expressions.len() != output.fields.len() {
                    return Err(invalid("projection width mismatch"));
                }
                Operator::project(
                    input(0)?,
                    output
                        .fields
                        .iter()
                        .zip(expressions)
                        .map(|(f, e)| (f.name.clone(), e))
                        .collect(),
                )?
            }
            Kind::Filter(expression) => Operator::filter(input(0)?, expression)?,
            Kind::EvaluateAt { at, offset_ms } => Operator::evaluate_at(input(0)?, at, offset_ms)?,
            Kind::TimeRange {
                time,
                end_offset_ms,
                width_ms,
                sample_value,
                latest_per_series,
                tumbling_window_ends,
                cover_level,
                anchored_at_ms,
            } => {
                let time_range = Operator::time_range(
                    input(0)?,
                    time,
                    end_offset_ms,
                    width_ms,
                    sample_value,
                    latest_per_series,
                )?;
                let time_range = match tumbling_window_ends {
                    Some(ends) if ends.from_epoch => {
                        time_range.with_tumbling_window_ends_from_epoch(ends.width_ms)?
                    }
                    Some(ends) => {
                        time_range.with_tumbling_window_ends(ends.width_ms, ends.shift_ms)?
                    }
                    None => time_range,
                };
                let time_range = match cover_level {
                    Some(selection) => {
                        time_range.with_cover_level(selection.level_widths_ms, selection.level)?
                    }
                    None => time_range,
                };
                match anchored_at_ms {
                    Some(at_ms) => time_range.anchored_at(at_ms)?,
                    None => time_range,
                }
            }
            Kind::Limit { n, offset, groups } => Operator::limit(input(0)?, n, offset, groups)?,
            Kind::Sort {
                keys,
                groups,
                fetch,
            } => Operator::sort(input(0)?, keys, groups, fetch)?,
            Kind::Window {
                intent,
                coordinate,
                value,
                groups,
                window,
                anchored_at_ms,
            } => {
                let operator =
                    Operator::window(input(0)?, *intent, coordinate, value, groups, window)?;
                match anchored_at_ms {
                    Some(at_ms) => operator.anchored_at(at_ms)?,
                    None => operator,
                }
            }
            Kind::Aggregate {
                groups,
                measures,
                filters,
                emit_empty_global,
            } => {
                if groups.len() + measures.len() != output.fields.len() {
                    return Err(invalid("aggregate width mismatch"));
                }
                let names = output.fields[groups.len()..].iter().map(|f| f.name.clone());
                Operator::aggregate(input(0)?, groups, names.zip(measures).collect())?
                    .with_measure_filters(filters)?
                    .with_emit_empty_global(emit_empty_global, None)?
            }
            Kind::SemiJoin {
                keys,
                require_complete_right,
            } => {
                let operator = Operator::semi_join(input(0)?, input(1)?, keys)?;
                if require_complete_right {
                    operator.require_complete_right()
                } else {
                    operator
                }
            }
            Kind::Join { kind, predicate } => Operator::relational_join(
                input(0)?,
                input(1)?,
                kind,
                // A compiled predicate reads no other operator.
                &planner_types::ir::Predicate(predicate.expression().map_operator_refs(
                    &mut |_| -> std::rc::Rc<planner_types::ir::OperatorNode> {
                        unreachable!("compiled expressions hold no operator reference")
                    },
                )),
                output.clone(),
            )?,
            Kind::PerGroupSummaryBuild {
                family,
                parameters,
                value,
                time,
                groups,
                filter,
                emit_empty_global,
                nan_ranked_last,
            } => with_filter(
                Operator::per_group_summary_build(
                    input(0)?,
                    family,
                    parameters,
                    value,
                    time,
                    groups,
                )?,
                filter,
            )?
            .with_emit_empty_global(emit_empty_global, None)?
            .with_nan_ranked_last(nan_ranked_last),
            Kind::PerGroupKeyedSummaryBuild {
                family,
                parameters,
                items,
                row_weight,
                groups,
                filter,
            } => with_filter(
                Operator::per_group_keyed_summary_build(
                    input(0)?,
                    family,
                    parameters,
                    items,
                    row_weight,
                    groups,
                )?,
                filter,
            )?,
            Kind::AllGroupsSummaryBuild {
                family,
                parameters,
                item,
                row_weight,
                groups,
                filter,
            } => with_filter(
                Operator::all_groups_summary_build(
                    input(0)?,
                    family,
                    parameters,
                    item,
                    row_weight,
                    groups,
                )?,
                filter,
            )?,
            Kind::KeyedEvaluation { state, k } => {
                Operator::keyed_evaluation(input(0)?, state, k, output.clone())?
            }
            Kind::SummaryMerge {
                state,
                groups,
                emit_empty_global,
                parameters,
                seal_output,
            } => {
                if !emit_empty_global && parameters.is_some() {
                    return Err(invalid(
                        "only a merge that outputs an empty global state takes parameters θ",
                    ));
                }
                let merge = Operator::summary_merge(input(0)?, state, groups)?
                    .with_emit_empty_global(emit_empty_global, parameters)?;
                if seal_output {
                    merge.with_sealed_output()
                } else {
                    merge
                }
            }
            Kind::Evaluation {
                state,
                query: SummaryEvaluation::Exact(evaluation),
            } => Operator::exact_evaluation(input(0)?, state, evaluation)?,
            Kind::Evaluation {
                state,
                query: SummaryEvaluation::Sketch(statistic),
            } => {
                // A compiled operator does not keep the build its states
                // came from; its output says what its value was read as.
                // Any other output type fails `with_output_schema` below.
                use planner_types::summary_type::ReadoutValue;
                let value = match output.fields.get(state) {
                    Some(field)
                        if field.dtype
                            == SummaryFamilyType::Plain(
                                statistic.output_type(ReadoutValue::SeriesSample),
                            ) =>
                    {
                        ReadoutValue::SeriesSample
                    }
                    _ => ReadoutValue::Column,
                };
                Operator::sketch_evaluation(input(0)?, state, statistic, value)?
            }
            Kind::SummaryJoin {
                state,
                partition_keys,
                query,
                parameter,
            } => {
                let operator = Operator::summary_join(
                    input(0)?,
                    input(1)?,
                    partition_keys,
                    query,
                    parameter,
                    output.clone(),
                )?;
                if !matches!(operator.kind, Kind::SummaryJoin { state: s, .. } if s == state) {
                    return Err(invalid("summary join state column differs"));
                }
                operator
            }
        }
        .with_output_schema(output)?;
        if serde_json::to_value(&op.kind).map_err(|error| invalid(&error.to_string()))?
            != expected_kind
        {
            return Err(invalid("operator contains inconsistent compiled fields"));
        }
        if op.inputs != inputs {
            return Err(invalid("operator input contracts differ"));
        }
        Ok(op)
    }
}

fn with_filter(operator: Operator, filter: Option<Box<Expression>>) -> Result<Operator, Error> {
    match filter {
        Some(filter) => operator.with_row_filter(*filter),
        None => Ok(operator),
    }
}
