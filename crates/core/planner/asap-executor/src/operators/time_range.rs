//! A `TimeRange` over a `Scan` or a tumbling-window chain: the rows of one
//! window on the time column, for a SQL table, a time series and a chain's
//! `window_end` alike. A time series' stale markers (the Prometheus
//! end-of-series NaN) are never rows; an ordinary NaN is. And a `TimeShift`
//! with an `@` anchor, which evaluates its input at the anchor's time.
use super::*;
use crate::values::arrow_columns::{float64_array, timestamp_array};
use crate::values::is_stale_marker;
use arrow::array::Array;
use planner_types::ir::operator::AtModifier;

impl Operator {
    /// The rows of `input` whose `time` lies in the window of a
    /// `TimeRange(width_ms)` over shifts summing to `end_offset_ms`: `(T -
    /// end_offset_ms - width_ms, T - end_offset_ms]` in a query run at `T`,
    /// `(window_end_ms - width_ms, window_end_ms]` in an ingestion run.
    /// With `sample_value`, a time series' value column, a stale marker is
    /// not a row. With `latest_per_series` (an instant window), only each
    /// series' latest row in the window is kept (of rows at one time, the
    /// first, which Prometheus keeps: in input order, so a series comes from
    /// one ordered input, not a `Union`, whose order is the order its
    /// inputs are polled), and none when that row is a stale marker; a
    /// series is the values of those columns (its labels).
    pub fn time_range(
        input: SchemaRef,
        time: usize,
        end_offset_ms: i64,
        width_ms: i64,
        sample_value: Option<usize>,
        latest_per_series: Option<Vec<usize>>,
    ) -> Result<Self, Error> {
        if width_ms < 0 || plain(&input, time)?.0 != &DataType::Timestamp {
            return Err(invalid("a time range reads a timestamp column"));
        }
        if let Some(value) = sample_value {
            if plain(&input, value)?.0 != &DataType::Float64 {
                return Err(invalid("a time series' sample value is Float64"));
            }
        }
        if let Some(series) = &latest_per_series {
            if sample_value.is_none() {
                return Err(invalid("an instant window reads a time series"));
            }
            validate_groups(&input, series)?;
        }
        Ok(Self {
            kind: Kind::TimeRange {
                time,
                end_offset_ms,
                width_ms,
                sample_value,
                latest_per_series,
                tumbling_window_ends: None,
                cover_level: None,
                anchored_at_ms: None,
            },
            inputs: vec![input.clone()],
            output: input,
        })
    }

    /// This range window over a time series with its stale markers kept as
    /// rows: the range a latest sample that a stale marker ends
    /// (`ExactKind::LastOrStaleMarker`) is built from.
    pub fn keeping_stale_markers(mut self) -> Result<Self, Error> {
        let Kind::TimeRange {
            sample_value,
            latest_per_series: None,
            ..
        } = &mut self.kind
        else {
            return Err(invalid("only a range window keeps stale markers"));
        };
        *sample_value = None;
        Ok(self)
    }

    /// This range window, or this range function over one, read under `@
    /// at_ms`: in a query run its window ends its offset before `at_ms`,
    /// whatever the evaluation time (an ingestion run keeps the window
    /// ending at its `window_end_ms`, as for any range). Example: `m[10s] @
    /// 1000 offset 5s`, at 1,000,000 ms with an end offset of 5,000 ms,
    /// keeps `(985,000, 995,000]`.
    pub fn anchored_at(mut self, at_ms: i64) -> Result<Self, Error> {
        let (Kind::TimeRange { anchored_at_ms, .. } | Kind::Window { anchored_at_ms, .. }) =
            &mut self.kind
        else {
            return Err(invalid("only a time range or a range function is anchored"));
        };
        *anchored_at_ms = Some(at_ms);
        Ok(self)
    }

    /// [`Self::with_tumbling_window_ends`] with the windows anchored at the
    /// epoch, `(k · width_ms, (k+1) · width_ms]`, whatever the range's end:
    /// a wider chain built from a narrower chain's windows, which end on
    /// the epoch grid. Example: windows of 300,000 ms over a range ending
    /// at 6,105,000: a row at 6,060,000 ends at 6,300,000.
    pub fn with_tumbling_window_ends_from_epoch(self, width_ms: i64) -> Result<Self, Error> {
        let mut operator = self.with_tumbling_window_ends(width_ms, 0)?;
        if let Kind::TimeRange {
            tumbling_window_ends: Some(ends),
            ..
        } = &mut operator.kind
        {
            ends.from_epoch = true;
        }
        Ok(operator)
    }

    /// This range window over a chain's windows (its `time` the chain's
    /// `window_end`), keeping only the windows a `TimeRangeCover` over
    /// chains of `level_widths_ms` (widest first) takes from level `level`
    /// at this run's window ([`cover_windows`]): the whole windows of that
    /// level the wider levels leave uncovered. Example: `(T - 1h, T]` with
    /// levels 5 min and 15 s at `T` = 100 h + 105 s keeps, of the 15 s
    /// level (level 1), the 13 windows ending in `(99 h + 105 s, 99 h + 300
    /// s]` and the 7 ending in `(100 h, 100 h + 105 s]`.
    ///
    /// [`cover_windows`]: planner_types::ir::operator::tumbling_window_chain::cover_windows
    pub fn with_cover_level(
        mut self,
        level_widths_ms: Vec<u64>,
        level: usize,
    ) -> Result<Self, Error> {
        let Kind::TimeRange {
            latest_per_series: None,
            tumbling_window_ends: None,
            cover_level: slot,
            ..
        } = &mut self.kind
        else {
            return Err(invalid("a cover level is a range window over a chain"));
        };
        if level >= level_widths_ms.len() || level_widths_ms.contains(&0) {
            return Err(invalid(
                "a cover level reads one of its positive-width levels",
            ));
        }
        *slot = Some(CoverLevelSelection {
            level_widths_ms,
            level,
        });
        Ok(self)
    }

    /// This range window (not an instant window), each kept row followed
    /// by the end of the tumbling window of `width_ms` its time lies in, in
    /// a trailing [`TUMBLING_WINDOW_END_COLUMN`]; the row's own time is
    /// kept, as a counter's samples need it. The windows count back from
    /// the range's end `E`: `(E - (k+1) · width_ms, E - k · width_ms]` ends
    /// at `E - k · width_ms`. A tumbling-window chain built for its readers
    /// groups its rows by that end. Example: with `E` = 600,000 and windows
    /// of 60,000 ms, rows at 540,001 and 600,000 end at 600,000, a row at
    /// 540,000 at 540,000.
    ///
    /// Each end is stamped `shift_ms` later: the chain reads its rows
    /// through `TimeShift`s summing to `shift_ms`, which keep the rows'
    /// own times, and its readers select its windows at their shifted
    /// ends. Example: with `shift_ms` = 30,000, the rows above end at
    /// 630,000 and 570,000.
    pub fn with_tumbling_window_ends(
        mut self,
        width_ms: i64,
        shift_ms: i64,
    ) -> Result<Self, Error> {
        let Kind::TimeRange {
            latest_per_series: None,
            tumbling_window_ends: slot,
            ..
        } = &mut self.kind
        else {
            return Err(invalid("tumbling-window ends need a range window"));
        };
        if width_ms <= 0 {
            return Err(invalid("a tumbling window has a positive width"));
        }
        if self
            .output
            .fields
            .iter()
            .any(|field| field.name == TUMBLING_WINDOW_END_COLUMN)
        {
            return Err(invalid("a range window's input already has a window end"));
        }
        *slot = Some(TumblingWindowEnds {
            width_ms,
            from_epoch: false,
            shift_ms,
        });
        let mut output = (*self.output).clone();
        output.fields.push(result_field(
            TUMBLING_WINDOW_END_COLUMN,
            DataType::Timestamp,
            false,
        ));
        self.output = Arc::new(output);
        Ok(self)
    }
}

/// Which windows a range window over a chain keeps as one level of a
/// `TimeRangeCover` ([`Operator::with_cover_level`]): those the cover over
/// chains of `level_widths_ms` takes from level `level`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct CoverLevelSelection {
    /// The cover's level widths, widest first.
    pub(super) level_widths_ms: Vec<u64>,
    /// The index of this level in `level_widths_ms`.
    pub(super) level: usize,
}

/// How a range window stamps each row with its tumbling window's end
/// ([`Operator::with_tumbling_window_ends`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct TumblingWindowEnds {
    /// The windows' width.
    pub(super) width_ms: i64,
    /// Whether the windows are anchored at the epoch
    /// ([`Operator::with_tumbling_window_ends_from_epoch`]), not counted
    /// back from the range's end.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) from_epoch: bool,
    /// How much later than its window's end each row is stamped: the sum
    /// of the `TimeShift`s the rows are read through
    /// ([`Operator::with_tumbling_window_ends`]); 0 from the epoch.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) shift_ms: i64,
}

fn is_zero(ms: &i64) -> bool {
    *ms == 0
}

/// The column [`Operator::with_tumbling_window_ends`] appends: each row's
/// tumbling window end.
pub(crate) const TUMBLING_WINDOW_END_COLUMN: &str = "$tumbling_window_end";

impl Operator {
    /// A `TimeShift { offset_ms, at }`: its rows are its input's, which a
    /// run evaluates once, at the anchor's time minus `offset_ms`
    /// ([`anchored_context`]).
    pub fn evaluate_at(input: SchemaRef, at: AtModifier, offset_ms: i64) -> Result<Self, Error> {
        Ok(Self {
            kind: Kind::EvaluateAt { at, offset_ms },
            inputs: vec![input.clone()],
            output: input,
        })
    }
}

/// The context an `@`-anchored input runs in: a query run evaluated at the
/// anchor's time minus `offset_ms`. `@ <t>` pins `t`; `@ start()` and `@
/// end()` the request's bounds ([`RunContext::with_query_range`]), which an
/// instant query (a run without them) has both at its evaluation time, as
/// in Prometheus. An ingestion run under `@ <t>` is the run that refreshes
/// a view once over the anchored window, so its input runs in the run's own
/// context; an ingestion run has no request, so no `@ start()` or `@ end()`.
pub(super) fn anchored_context(
    at: AtModifier,
    offset_ms: i64,
    context: &RunContext,
) -> Result<RunContext, Error> {
    let crate::runtime::Scope::Query { evaluation_time_ms } = context.scope else {
        return match at {
            AtModifier::Timestamp(_) => Ok(context.clone()),
            AtModifier::Start | AtModifier::End => Err(invalid(
                "an @ start() or @ end() node is evaluated only at query time",
            )),
        };
    };
    let (start, end) = context
        .query_range()
        .unwrap_or((evaluation_time_ms, evaluation_time_ms));
    let anchor = match at {
        AtModifier::Timestamp(ms) => ms,
        AtModifier::Start => start,
        AtModifier::End => end,
    };
    let time = anchor
        .checked_sub(offset_ms)
        .ok_or_else(|| invalid("anchored time overflows Int64"))?;
    Ok(context.at_evaluation_time(time))
}

/// An `@`-anchored node's rows: its input's, unchanged.
pub(super) fn execute_evaluate_at<'a>(
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let input = inputs
        .pop()
        .ok_or_else(|| invalid("anchored input missing"))?;
    Ok(input
        .map(move |batch| {
            if context.is_cancelled() {
                return Err(Error::Cancelled);
            }
            Ok((*batch?).clone())
        })
        .boxed_local())
}

/// `(start, end]` of a window `width_ms` wide in this run: ending
/// `end_offset_ms` before the evaluation time `T` in a query run; ending at
/// the run's `window_end_ms` in an ingestion run, which builds the window
/// the shifts select (the shifts say which window a query reads, the
/// ingestion run's window which one it builds).
pub(super) fn window(
    end_offset_ms: i64,
    width_ms: i64,
    context: &RunContext,
) -> Result<(i64, i64), Error> {
    let end = match context.scope {
        crate::runtime::Scope::Query {
            evaluation_time_ms, ..
        } => evaluation_time_ms
            .checked_sub(end_offset_ms)
            .ok_or_else(|| invalid("time range overflows Int64"))?,
        crate::runtime::Scope::Ingestion { window_end_ms, .. } => window_end_ms,
    };
    let start = end
        .checked_sub(width_ms)
        .ok_or_else(|| invalid("time range overflows Int64"))?;
    Ok((start, end))
}

/// `(start, end]` of `window` in a run, as [`window`] reads it.
pub(super) fn time_window_bounds(
    window: planner_types::plan::TimeWindow,
    context: &RunContext,
) -> Result<(i64, i64), Error> {
    let millis = |ms: u64| i64::try_from(ms).map_err(|_| invalid("time range overflows Int64"));
    self::window(
        millis(window.ends_before_evaluation_ms)?,
        millis(window.length_ms)?,
        context,
    )
}

pub(super) fn execute<'a>(
    operator: &'a Operator,
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let Kind::TimeRange {
        time,
        end_offset_ms,
        width_ms,
        sample_value,
        ref latest_per_series,
        tumbling_window_ends,
        ref cover_level,
        anchored_at_ms,
    } = operator.kind
    else {
        unreachable!()
    };
    let input = inputs
        .pop()
        .ok_or_else(|| invalid("time range input missing"))?;
    let (start, end) = match (anchored_at_ms, &context.scope) {
        (Some(at_ms), crate::runtime::Scope::Query { .. }) => {
            window(end_offset_ms, width_ms, &context.at_evaluation_time(at_ms))?
        }
        _ => window(end_offset_ms, width_ms, &context)?,
    };
    // A cover level's windows: the ends it takes in this run.
    // Off the narrowest level's grid no set of whole windows is the range:
    // refused, not answered from part of it.
    let cover_ends: std::sync::Arc<Option<std::collections::BTreeSet<i64>>> = std::sync::Arc::new(
        cover_level
            .as_ref()
            .map(|selection| {
                planner_types::ir::operator::tumbling_window_chain::cover_level_window_ends(
                    start,
                    end,
                    &selection.level_widths_ms,
                    selection.level,
                )
                .map(|window_ends| window_ends.into_iter().collect())
            })
            .transpose()
            .map_err(|error| Error::Invalid(error.to_string()))?,
    );
    // Whether each row is in the window and, for a range window, not a
    // stale marker.
    let kept =
        move |batch: &Batch, drop_stale: bool| -> Result<arrow::array::BooleanArray, Error> {
            let times = timestamp_array(batch.column(time))
                .ok_or_else(|| invalid("time range column is not a timestamp"))?;
            let values = match sample_value.filter(|_| drop_stale) {
                Some(value) => Some(
                    float64_array(batch.column(value))
                        .ok_or_else(|| invalid("sample value is not Float64"))?,
                ),
                None => None,
            };
            // A bit per row, without a validity buffer: each row is kept or
            // not.
            Ok(arrow::array::BooleanArray::new(
                arrow::buffer::BooleanBuffer::collect_bool(batch.num_rows(), |row| {
                    let in_window = times.is_valid(row) && {
                        let t = times.value(row);
                        start < t
                            && t <= end
                            && cover_ends
                                .as_ref()
                                .as_ref()
                                .is_none_or(|ends| ends.contains(&t))
                    };
                    let stale = values.is_some_and(|values| {
                        values.is_valid(row) && is_stale_marker(values.value(row))
                    });
                    in_window && !stale
                }),
                None,
            ))
        };
    let Some(series) = latest_per_series else {
        return Ok(input
            .map(move |batch| {
                if context.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let batch = batch?;
                let keep = kept(&batch, true)?;
                let batch = if keep.true_count() == batch.num_rows() {
                    (*batch).clone()
                } else {
                    batch.filter(&keep)?
                };
                match tumbling_window_ends {
                    Some(ends) => window_ends(batch, &operator.output, time, end, ends),
                    None => Ok(batch),
                }
            })
            .boxed_local());
    };
    let series = series.clone();
    Ok(futures::stream::once(async move {
        let input = collect_batch(input, &operator.inputs[0], &context).await?;
        // The rows in the window, stale markers included: a series whose
        // latest sample is one has ended.
        let in_window = input.batch.filter(&kept(&input.batch, false)?)?;
        let times = timestamp_array(in_window.column(time))
            .expect("checked timestamps")
            .clone();
        let mut table = super::group_table::GroupTable::new(series);
        let mut work = Cooperative::new(&context);
        let mut workspace = Workspace::new(&context)?;
        let series_of_row =
            chunked_group_ids(&mut table, &in_window, &mut workspace, 0, &mut work).await?;
        // Each series' latest row; of rows at one time, the first.
        let mut latest: Vec<Option<u32>> = vec![None; table.len()];
        for (row, &series) in series_of_row.iter().enumerate() {
            let slot = &mut latest[series as usize];
            if slot.is_none_or(|previous| times.value(row) > times.value(previous as usize)) {
                *slot = Some(row as u32);
            }
        }
        workspace.set_bytes(table.memory_bytes() + latest.len() * 8)?;
        let latest = in_window.take(&arrow::array::UInt32Array::from(
            table
                .groups_in_key_order()
                .into_iter()
                .filter_map(|series| latest[series as usize])
                .collect::<Vec<_>>(),
        ))?;
        // Then a series whose latest sample is a stale marker has no row.
        let keep = kept(&latest, true)?;
        latest.filter(&keep)
    })
    .boxed_local())
}

/// `batch` (its rows in `(.., end]`) as `output`: each row followed by the
/// end of its `time`'s tumbling window of `width_ms` counted back from
/// `end` ([`Operator::with_tumbling_window_ends`]).
fn window_ends(
    batch: Batch,
    output: &SchemaRef,
    time: usize,
    end: i64,
    TumblingWindowEnds {
        width_ms,
        from_epoch,
        shift_ms,
    }: TumblingWindowEnds,
) -> Result<Batch, Error> {
    let times = timestamp_array(batch.column(time))
        .ok_or_else(|| invalid("time range column is not a timestamp"))?;
    // `end - t` is in `[k · width_ms, (k+1) · width_ms)` for the window
    // ending at `end - k · width_ms`, stamped `shift_ms` later; from the
    // epoch, `t` is in `(k · width_ms, (k+1) · width_ms]`.
    let ends: arrow::array::TimestampMillisecondArray = times
        .iter()
        .map(|t| {
            t.map(|t| match from_epoch {
                true => (t - 1).div_euclid(width_ms) * width_ms + width_ms,
                false => end - (end - t) / width_ms * width_ms + shift_ms,
            })
        })
        .collect();
    batch.with_appended_column(
        output.clone(),
        std::sync::Arc::new(ends) as arrow::array::ArrayRef,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::PhysicalDAG;
    use crate::runtime::{Limits, Scope};
    use futures::executor::block_on;
    use planner_types::stages::Lifetime;

    const MINUTE_MS: i64 = 60_000;

    // A range window with tumbling-window ends: at T = 10m, `(T - 3m, T]`
    // in windows of 1 minute keeps the rows at 7m (out), 7m + 1 ms, 8m,
    // 9m 30 s and 10m, each keeping its time and followed, in
    // `TUMBLING_WINDOW_END_COLUMN`, by its window's end: 8m, 8m, 10m and
    // 10m.
    #[test]
    fn a_range_window_stamps_each_row_with_its_tumbling_windows_end() {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                SummaryField::plain("job", DataType::Utf8, false),
                SummaryField::plain("ts", DataType::Timestamp, false),
                SummaryField::plain("value", DataType::Float64, false),
            ],
            1,
            vec![],
        ));
        let times = [
            7 * MINUTE_MS,
            7 * MINUTE_MS + 1,
            8 * MINUTE_MS,
            570_000,
            10 * MINUTE_MS,
        ];
        let rows = times
            .iter()
            .map(|&t| {
                vec![
                    Value::Utf8("a".into()),
                    Value::Timestamp(t),
                    Value::Float64(1.0),
                ]
            })
            .collect();
        let batch = Batch::try_new(schema.clone(), rows).unwrap();
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(schema.clone(), vec![batch]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        let window = Operator::time_range(schema, 1, 0, 3 * MINUTE_MS, None, None)
            .unwrap()
            .with_tumbling_window_ends(MINUTE_MS, 0)
            .unwrap();
        let output = window.schema();
        let end = output
            .fields
            .iter()
            .position(|field| field.name == TUMBLING_WINDOW_END_COLUMN)
            .unwrap();
        dag.add(1, vec![0], window, Lifetime::None).unwrap();
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: 10 * MINUTE_MS,
            },
            Limits::default(),
        )
        .unwrap();
        let mut outputs = dag.execute(&[1], context).unwrap();
        let rows = block_on(async {
            let mut rows = Vec::new();
            while let Some(batch) = outputs[0].next().await {
                rows.extend(batch.unwrap().to_rows());
            }
            rows
        });
        // Each kept row's own time and, appended, its window's end.
        let times_and_ends: Vec<(i64, i64)> = rows
            .into_iter()
            .map(|row| match (&row[1], &row[end]) {
                (Value::Timestamp(time), Value::Timestamp(end)) => (*time, *end),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            times_and_ends,
            [
                (7 * MINUTE_MS + 1, 8 * MINUTE_MS),
                (8 * MINUTE_MS, 8 * MINUTE_MS),
                (570_000, 10 * MINUTE_MS),
                (10 * MINUTE_MS, 10 * MINUTE_MS),
            ]
        );
    }
}
