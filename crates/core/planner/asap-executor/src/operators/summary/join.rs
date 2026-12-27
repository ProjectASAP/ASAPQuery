//! `SummaryJoin`, the per-binding readout: one estimate per row of its
//! outer input (the rows bound to a free variable), read from the state its
//! partition keys select at the row's parameter.
//!
//! Example: `count(*) … WHERE host = $H` over one Count-Min over `host`:
//! for the bound row `(h0)`, the state's point count of item `h0`.

use super::*;
use crate::summaries::state_column_updater::item_text;
use planner_types::ir::scalar::ColumnRef;
use planner_types::summary_type::{ReadoutValue, SketchStatistic, StatisticKind};

impl Operator {
    /// The per-binding readout of `inner`'s states (one per value of its
    /// partition columns, the state its first summary column) for each row
    /// of `outer`: `partition_keys` pairs an outer column with an inner
    /// partition column (empty when `inner` holds one state); `query` is
    /// read at the outer row's `parameter` column: `ItemFrequency` the
    /// count of the row's item, `Rank` the count of values above the row's
    /// threshold (the state's count minus its rank there). The output is
    /// the outer row, then the estimate: a count read into a column
    /// ([`ReadoutValue::count_type`]), made whole as a sketch evaluation's
    /// is ([`whole_estimate`]).
    pub fn summary_join(
        inner: SchemaRef,
        outer: SchemaRef,
        partition_keys: Vec<(usize, usize)>,
        query: StatisticKind,
        parameter: usize,
        output: SchemaRef,
    ) -> Result<Self, Error> {
        let state = inner
            .fields
            .iter()
            .position(|field| !matches!(field.dtype, SummaryFamilyType::Plain(_)))
            .ok_or_else(|| {
                invalid(&format!(
                    "a per-binding readout reads states: {:?} | {:?}",
                    inner.fields, outer.fields
                ))
            })?;
        if !matches!(query, StatisticKind::ItemFrequency | StatisticKind::Rank) {
            return Err(invalid("a per-binding readout reads ItemFrequency or Rank"));
        }
        for &(o, i) in &partition_keys {
            plain(&outer, o)?;
            plain(&inner, i)?;
        }
        plain(&outer, parameter)?;
        if output.fields.len() != outer.fields.len() + 1
            || output.fields[..outer.fields.len()] != outer.fields[..]
            || output.fields.last().map(|field| &field.dtype)
                != Some(&SummaryFamilyType::Plain(ReadoutValue::Column.count_type()))
        {
            return Err(invalid(
                "a per-binding readout outputs its outer row and one count",
            ));
        }
        Ok(Self {
            kind: Kind::SummaryJoin {
                state,
                partition_keys,
                query,
                parameter,
            },
            inputs: vec![inner, outer],
            output,
        })
    }
}

/// Runs a `SummaryJoin`: its inputs are the states, then the outer rows.
/// An outer row with a NULL key or parameter, or with no state for its
/// key, reads 0 (no row was counted for it, as `count(*) … WHERE host =
/// NULL` counts none); a state row with a NULL key is never read, and two
/// state rows for one key are an error.
pub(in crate::operators) fn execute<'a>(
    operator: &'a Operator,
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let Kind::SummaryJoin {
        state,
        partition_keys,
        query,
        parameter,
    } = &operator.kind
    else {
        unreachable!("a SummaryJoin")
    };
    let outer = inputs.pop().ok_or_else(|| invalid("outer input missing"))?;
    let inner = inputs.pop().ok_or_else(|| invalid("inner input missing"))?;
    Ok(futures::stream::once(async move {
        let (inner, outer) = futures::try_join!(
            collect_batch(inner, &operator.inputs[0], &context),
            collect_batch(outer, &operator.inputs[1], &context)
        )?;
        let (inner, outer) = (&inner.batch, &outer.batch);
        let (states, indices) = state_indices(inner, *state)?;
        // Each row's partition key over `columns`, by its values' text;
        // `None` when one is NULL.
        let keys = |batch: &Batch, columns: &mut dyn Iterator<Item = usize>| {
            let decoded: Vec<Vec<Value>> = columns
                .map(|column| {
                    let SummaryFamilyType::Plain(dtype) = &batch.schema().fields[column].dtype
                    else {
                        unreachable!("validated plain key column")
                    };
                    crate::arrow_columns::decode(
                        batch.column(column).as_ref(),
                        dtype,
                        ColumnDepth::BatchColumn,
                    )
                })
                .collect();
            (0..batch.num_rows())
                .map(|row| {
                    decoded
                        .iter()
                        .map(|values| match &values[row] {
                            Value::Null => Ok(None),
                            value => item_text(value).map(Some),
                        })
                        .collect::<Result<Option<Vec<_>>, Error>>()
                })
                .collect::<Result<Vec<_>, Error>>()
        };
        let mut state_of_key = std::collections::HashMap::new();
        let inner_keys = keys(inner, &mut partition_keys.iter().map(|&(_, i)| i))?;
        for (row, key) in inner_keys.into_iter().enumerate() {
            let Some(key) = key else {
                continue;
            };
            if state_of_key
                .insert(key, indices.value(row) as usize)
                .is_some()
            {
                return Err(invalid(
                    "a per-binding readout reads one state per partition key",
                ));
            }
        }
        let outer_keys = keys(outer, &mut partition_keys.iter().map(|&(o, _)| o))?;
        let mut rows = outer.to_rows();
        for (values, key) in rows.iter_mut().zip(outer_keys) {
            let parameter = values[*parameter].clone();
            // A NULL key or parameter, or no state for the row's key: no row
            // was counted for it.
            let state = match (key, &parameter) {
                (Some(key), parameter) if !matches!(parameter, Value::Null) => {
                    state_of_key.get(&key)
                }
                _ => None,
            };
            let estimate = match state {
                None => 0.0,
                Some(&index) => {
                    let summary = states.state(index);
                    let estimate = |statistic: &SketchStatistic| {
                        summary
                            .estimate(statistic)
                            .map_err(|e| Error::Operator(e.to_string()))
                    };
                    match query {
                        StatisticKind::ItemFrequency => estimate(&SketchStatistic::PointCount {
                            key: ColumnRef::SampleValue,
                            value: Some(item_text(&parameter)?),
                        })?,
                        _ => {
                            let threshold = match &parameter {
                                Value::Float64(x) => *x,
                                Value::Int64(n) => *n as f64,
                                other => {
                                    return Err(invalid(&format!(
                                        "a rank threshold cannot be {other:?}"
                                    )))
                                }
                            };
                            // The values above the threshold: those at most
                            // +Inf less those at most it, so a NaN (above no
                            // threshold in PromQL or SQL) is never counted.
                            let numbers = SketchStatistic::Rank {
                                value: f64::INFINITY,
                            };
                            estimate(&numbers)?
                                - estimate(&SketchStatistic::Rank { value: threshold })?
                        }
                    }
                }
            };
            values.push(Value::Int64(whole_estimate(
                estimate,
                *query,
                states.family(),
            )?));
        }
        let batch = Batch::try_new(operator.output.clone(), rows)?;
        let _reservation = context.reserve(batch.memory_bytes())?;
        Ok(batch)
    })
    .boxed_local())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::PhysicalDAG;
    use crate::runtime::{Limits, Scope};
    use crate::summary_kernels::DatasketchesKLLAccumulator;
    use futures::executor::block_on;
    use planner_types::stages::Lifetime;
    use planner_types::summary_type::SketchAlgorithm;
    use std::sync::Arc;

    /// `(host, state)` rows: one KLL per `(host, values)` given.
    fn kll_states(states: &[(&str, &[f64])]) -> Batch {
        let family = SummaryFamilyType::Sketch(SketchAlgorithm::KLL);
        let schema = Arc::new(Schema::new(vec![
            SummaryField::plain("host", DataType::Utf8, false),
            SummaryField::new("state", family.clone(), false),
        ]));
        let rows = states
            .iter()
            .map(|(host, values)| {
                let mut kll = DatasketchesKLLAccumulator::new(200);
                for &value in *values {
                    kll.update(value);
                }
                vec![
                    Value::Utf8((*host).into()),
                    Value::Summary {
                        family: family.clone(),
                        state: Arc::new(kll),
                    },
                ]
            })
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    /// `(host, threshold)` rows bound to a free variable, either may be NULL.
    fn bindings(rows: &[(Value, Value)]) -> Batch {
        let schema = Arc::new(Schema::new(vec![
            SummaryField::plain("host", DataType::Utf8, true),
            SummaryField::plain("threshold", DataType::Float64, true),
        ]));
        let rows = rows
            .iter()
            .map(|(host, threshold)| vec![host.clone(), threshold.clone()])
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    /// The per-binding readout of the values above each binding row's
    /// threshold (`Rank`) in the state of the row's host: each output row's
    /// count, in binding order.
    fn counts_above(states: Batch, bound: Batch) -> Result<Vec<f64>, Error> {
        join_counts(states, bound, StatisticKind::Rank)
    }

    /// The per-binding readout `query` of each binding row's parameter
    /// (column 1) in the state of its host: each output row's count.
    fn join_counts(states: Batch, bound: Batch, query: StatisticKind) -> Result<Vec<f64>, Error> {
        let inner = states.schema().clone();
        let outer = bound.schema().clone();
        let mut fields = outer.fields.clone();
        fields.push(SummaryField::plain("n", DataType::Int64, false));
        let operator = Operator::summary_join(
            inner.clone(),
            outer.clone(),
            vec![(0, 0)],
            query,
            1,
            Arc::new(Schema::new(fields)),
        )?;
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(inner, vec![states])?,
            Lifetime::None,
        )?;
        dag.add(
            1,
            vec![],
            Operator::source(outer, vec![bound])?,
            Lifetime::None,
        )?;
        dag.add(2, vec![0, 1], operator, Lifetime::None)?;
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: 0,
            },
            Limits::default(),
        )?;
        let mut outputs = dag.execute(&[2], context)?;
        block_on(async {
            let mut counts = Vec::new();
            while let Some(batch) = outputs[0].next().await {
                counts.extend(batch?.to_rows().into_iter().map(|row| match row.last() {
                    Some(Value::Int64(count)) => *count as f64,
                    other => panic!("an Int64 count, got {other:?}"),
                }));
            }
            Ok(counts)
        })
    }

    /// Over host `a`'s KLL of 1..=10: above the stored value 5, the 5
    /// values 6..=10 (its count minus its rank there); a NULL threshold,
    /// a NULL host and a host with no state count none.
    #[test]
    fn a_rank_readout_counts_the_values_above_each_bound_threshold() {
        let values: Vec<f64> = (1..=10).map(f64::from).collect();
        let host = |h: &str| Value::Utf8(h.into());
        let counts = counts_above(
            kll_states(&[("a", &values)]),
            bindings(&[
                (host("a"), Value::Float64(5.0)),
                (host("a"), Value::Null),
                (Value::Null, Value::Float64(5.0)),
                (host("b"), Value::Float64(5.0)),
            ]),
        )
        .unwrap();
        assert_eq!(counts, [5.0, 0.0, 0.0, 0.0]);
    }

    /// A NaN is above no threshold (`x > T` never holds for NaN, in PromQL
    /// or SQL), whichever end its sign ranks it at: over 1..=10 and a NaN,
    /// still 5 values above 5.
    #[test]
    fn a_rank_readout_never_counts_a_nan_above_a_threshold() {
        use crate::summary_kernels::datasketches_kll::ranked_nan;
        let host = |h: &str| Value::Utf8(h.into());
        for ranked_last in [false, true] {
            let mut values: Vec<f64> = (1..=10).map(f64::from).collect();
            values.push(ranked_nan(ranked_last));
            let counts = counts_above(
                kll_states(&[("a", &values)]),
                bindings(&[(host("a"), Value::Float64(5.0))]),
            )
            .unwrap();
            assert_eq!(counts, [5.0], "{ranked_last}");
        }
    }

    /// An item frequency is a count of unit or weighted updates that a
    /// frequency sketch never underestimates, so a fractional one (a
    /// weighted Count-Min's 2.5) reads its floor; a negative one is not a
    /// count and is refused.
    #[test]
    fn an_item_frequency_reads_its_floor_and_a_negative_one_is_refused() {
        let family = SummaryFamilyType::Sketch(SketchAlgorithm::CountMinSketch);
        let states = |weight: f64| {
            let mut cms = crate::summary_kernels::CountMinSketchAccumulator::new(3, 64).unwrap();
            cms.update("x", weight);
            let schema = Arc::new(Schema::new(vec![
                SummaryField::plain("host", DataType::Utf8, false),
                SummaryField::new("state", family.clone(), false),
            ]));
            Batch::try_new(
                schema,
                vec![vec![
                    Value::Utf8("a".into()),
                    Value::Summary {
                        family: family.clone(),
                        state: Arc::new(cms),
                    },
                ]],
            )
            .unwrap()
        };
        let bound = || {
            let schema = Arc::new(Schema::new(vec![
                SummaryField::plain("host", DataType::Utf8, false),
                SummaryField::plain("item", DataType::Utf8, false),
            ]));
            Batch::try_new(
                schema,
                vec![vec![Value::Utf8("a".into()), Value::Utf8("x".into())]],
            )
            .unwrap()
        };
        let counts = join_counts(states(2.5), bound(), StatisticKind::ItemFrequency).unwrap();
        assert_eq!(counts, [2.0]);
        let error = join_counts(states(-3.0), bound(), StatisticKind::ItemFrequency)
            .unwrap_err()
            .to_string();
        assert!(error.contains("not a count"), "{error}");
    }

    /// Two states for one key: which one a binding row reads is ambiguous,
    /// so the readout fails.
    #[test]
    fn two_states_for_one_key_are_an_error() {
        let result = counts_above(
            kll_states(&[("a", &[1.0]), ("a", &[2.0])]),
            bindings(&[(Value::Utf8("a".into()), Value::Float64(0.0))]),
        );
        assert!(result.is_err(), "two states for one key were read");
    }
}
