//! Column lineage and value sign: two per-column group properties
//! (concepts doc, section 3, "Column lineage" and "Value sign"), derived
//! together, once per group, from the input groups' and, for a `Scan`, from
//! its source's columns and the signs the data workload declares for them.
//! One per-operator column layout says which input column each output
//! column copies (lineage and sign kept) and which it computes (lineage
//! `Computed` by this group, the sign by the operator's rule). Error
//! contracts that hold only for values of one sign read the sign;
//! aggregate coverage names a selection's columns by the lineage.

// Each rule here answers per operator (or per expression, measure or
// operator kind) and lists every variant: a wildcard arm would give a new
// operator a default lineage, which bounds and coverage then trust,
// instead of failing the build (under `-D warnings`). Clippy does not
// check `if let`, `matches!` or a match on a tuple, so they stay only for
// a check of one variant's identity, where every other variant's answer
// is "no" by definition: "is it a source column" (only a copied source
// column has a scan to shift or a lineage to keep), "is it one top-k
// measure" (only a top-k returns its input's ranked rows), "is it `or`"
// (only `or` keeps both sides' rows), and "is it a merge of one
// `SummaryTumblingWindowChain`" (only a chain's windows merge into its
// build over a range). The tuple match in `arithmetic_sign` ends in `_ =>
// Unknown`, unchecked, where `Unknown` is the safe answer for any
// operator or sign it does not list.
#![warn(
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]

use asap_types::ir::operator::non_asap::measure_values;
use asap_types::ir::Slot;
use std::collections::BTreeMap;

use super::{MemoGroupAsInput, MemoGroupId};
use asap_types::ir::operator::arguments::{
    BinaryOpKind, GroupSide, JoinKind, PromQLVectorSetOpKind, Reduction, Source, SourceColumn,
};
use asap_types::ir::operator::asap::{summary_agg_layout, summary_build};
use asap_types::ir::operator::input::OperatorInput;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::scalar::expr_ir::{ArithmeticOpKind, ScalarValue};
use asap_types::ir::scalar::{resolve_column_ref, ColumnRef, ProjectItem, ScalarExpr};
use asap_types::ir::schema::aggregate_schema::{aggregate_output, OutputColumnSource};
use asap_types::ir::schema::topk::{ranked_row_projection, topk_output_name};
use asap_types::ir::schema::{ColumnId, DataType, FieldDataType, Schema};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::plan::ValueSign;
use asap_types::summary_type::{
    SamplingKind, SamplingParams, SketchStatistic, StatModelKind, StatModelParams,
    SummaryInputExpr, SummaryTypeCapability, SummaryUpdate, WaveletKind, WaveletParams,
};
use asap_types::workload::bounds::{declared_column_sign, source_name};
use asap_types::workload::{series_facts, SourceFacts};

/// Where an output column's values come from, a group property derived
/// from the input groups (concepts doc, section 3, "Column lineage"). It
/// names a column across groups where a schema field's name cannot: two
/// join sides' columns of one name have different lineage, a self-join's
/// two scans of one source have different scan ordinals, and a renamed
/// column keeps its lineage. A column passed through unchanged keeps its
/// input column's lineage, so two columns have equal lineage only when
/// they hold the same values: the same column of the same scan, or the
/// same computation. Aggregate coverage names a selection's column by its
/// source column.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnLineage {
    /// Copied unchanged from a column of one scan of a source.
    SourceColumn(SourceColumn),
    /// Column `column` of memo group `group`, where it was computed: a
    /// measure, an expression, a summary state or a readout, a column
    /// the inputs of a union-like operator (`SetOp`, `Concat`,
    /// `SummaryMerge`) disagree on, or a column of an outer join's nullable
    /// side, which holds a NULL its source may not.
    Computed {
        group: MemoGroupId,
        column: ColumnId,
    },
}

use ValueSign::{NonNegative, NonPositive, Unknown};

type Input<'m> = MemoGroupAsInput<'m>;

/// One output column's lineage and sign.
#[derive(Clone)]
struct ColumnProperties {
    /// `None` for a column the group being derived computes: its lineage
    /// is `Computed` by that group at the column's final position.
    lineage: Option<ColumnLineage>,
    sign: ValueSign,
}

/// A column the operator computes, with no sign known.
impl Default for ColumnProperties {
    fn default() -> Self {
        Self::computed(Unknown)
    }
}

/// `columns` columns the operator computes, with no sign known.
fn all_computed(columns: usize) -> Vec<ColumnProperties> {
    vec![ColumnProperties::default(); columns]
}

impl ColumnProperties {
    /// A column the operator computes, with values of `sign`.
    fn computed(sign: ValueSign) -> Self {
        Self {
            lineage: None,
            sign,
        }
    }

    /// What two inputs' columns at one position agree on: each property
    /// where they are equal, else computed by this group / `Unknown`.
    fn agreed_with(self, other: &Self) -> Self {
        Self {
            lineage: self
                .lineage
                .filter(|lineage| other.lineage.as_ref() == Some(lineage)),
            sign: agree(self.sign, other.sign),
        }
    }
}

/// The lineage and sign of each column of `output`, the output schema of
/// `operator` computed by memo group `group`, from its input groups'
/// `column_lineage` and `column_signs` and, for a `Scan`, its source and
/// `source_facts`.
pub(super) fn column_lineage_and_signs(
    group: MemoGroupId,
    operator: &Operator<Input<'_>>,
    output: &Schema,
    source_facts: &BTreeMap<String, SourceFacts>,
) -> (Vec<ColumnLineage>, Vec<ValueSign>) {
    let columns = match operator {
        Operator::NonASAP(op) => non_asap_columns(op, output, source_facts),
        Operator::ASAP(op) => asap_columns(op, output),
    };
    debug_assert_eq!(
        columns.len(),
        output.fields.len(),
        "one lineage and sign per output column of {}",
        operator.kind_name()
    );
    columns
        .into_iter()
        .enumerate()
        .map(|(index, properties)| {
            let lineage = properties.lineage.unwrap_or(ColumnLineage::Computed {
                group,
                column: index,
            });
            (lineage, properties.sign)
        })
        .unzip()
}

/// The columns of a memo group, read from its `group_properties`.
fn columns_of(input: &Input<'_>) -> Vec<ColumnProperties> {
    let properties = input.group_properties();
    properties
        .column_lineage
        .iter()
        .zip(&properties.column_signs)
        .map(|(lineage, &sign)| ColumnProperties {
            lineage: Some(lineage.clone()),
            sign,
        })
        .collect()
}

/// `right`, the columns of an input whose rows pair with `left`'s (a
/// `Join`'s right side, or the "one" side of a many-to-one vector match),
/// moved to the scans after `left`'s: a source column of a source `left`
/// also scans gets its scan ordinal shifted by `left`'s largest for that
/// source, plus one. Paired rows can be any two rows of the source, so the
/// two sides name different scans: a self-join's `a.src` and `b.src`, or
/// `job` and `instance` of `m{side="l"} * on(x) group_left(instance)
/// m{side="r"}`, each pair taken from a different series.
fn after_left_scans(
    left: &[ColumnProperties],
    mut right: Vec<ColumnProperties>,
) -> Vec<ColumnProperties> {
    let mut first_free_scan: BTreeMap<&Source, u32> = BTreeMap::new();
    for column in left {
        if let Some(ColumnLineage::SourceColumn(source_column)) = &column.lineage {
            let free = first_free_scan.entry(&source_column.source).or_default();
            *free = (*free).max(source_column.scan_ordinal + 1);
        }
    }
    for column in &mut right {
        if let Some(ColumnLineage::SourceColumn(source_column)) = &mut column.lineage {
            if let Some(shift) = first_free_scan.get(&source_column.source) {
                source_column.scan_ordinal += shift;
            }
        }
    }
    right
}

fn non_asap_columns(
    op: &NonASAPOp<Input<'_>>,
    output: &Schema,
    source_facts: &BTreeMap<String, SourceFacts>,
) -> Vec<ColumnProperties> {
    use NonASAPOp::*;
    match op {
        // Each column copied from its source, with the sign its source's
        // facts declare (`declared_sign`): e.g. a counter's `value` is
        // non-negative unless it declares another sign.
        Scan { source, schema, .. } => {
            let facts = series_facts(source_facts, source_name(source));
            schema
                .fields
                .iter()
                .map(|field| ColumnProperties {
                    sign: declared_column_sign(facts, &field.name),
                    lineage: Some(ColumnLineage::SourceColumn(SourceColumn {
                        source: source.clone(),
                        scan_ordinal: 0,
                        column: field.name.clone(),
                    })),
                })
                .collect()
        }
        Values { .. } | FreeVariableRelation { .. } => all_computed(output.fields.len()),
        // The scalar's value, every other column `Unknown`.
        PromqlVectorFromScalar(expr) => {
            let mut columns = all_computed(output.fields.len());
            if let Ok(value) = resolve_column_ref(&ColumnRef::SampleValue, output) {
                columns[value] =
                    ColumnProperties::computed(expression_sign(expr, &[], &Schema::new(vec![])));
            }
            columns
        }
        Filter { child, .. }
        | Sort { child, .. }
        | Limit { child, .. }
        | Dedup { child, .. }
        | TimeRange { child, .. }
        | TimeShift { child, .. }
        | PromqlSubquery { child, .. }
        | PromqlSeriesSample { child, .. }
        | PromqlInfoEnrich { child, .. } => columns_of(child),
        // The relabeled column is written; every other column is copied.
        PromqlRelabel { dst, child, .. } => {
            let mut columns = columns_of(child);
            let written = ColumnProperties::default();
            match child.schema().column_id(dst) {
                Some(column) => columns[column] = written,
                None => columns.push(written),
            }
            columns
        }
        Project { cols, child, .. } => project_columns(cols, child),
        Aggregate {
            reduction,
            measures,
            output_names,
            child,
            ..
        } => {
            let (Slot::Value(reduction), Ok(measures)) = (reduction, measure_values(measures))
            else {
                return all_computed(output.fields.len());
            };
            if let [AggIntent::TopK { k, .. }] = measures.as_slice() {
                // The ranked rows, projected: each column copied.
                let name = topk_output_name(k, output_names);
                return match ranked_row_projection(child, reduction, &name) {
                    Ok(cols) => project_columns(&cols, child),
                    Err(_) => all_computed(output.fields.len()),
                };
            }
            aggregate_columns(child, reduction, &measures, output)
        }
        // The left side's columns, then the right side's after the left's
        // scans. An outer join's nullable side holds a NULL its source may
        // not: `flows f LEFT JOIN hosts h` gives `h.region` NULL for a flow
        // no host matches. Its columns no longer hold their source column's
        // values, so they are computed by the join.
        Join {
            kind, left, right, ..
        } => {
            let (left_nullable, right_nullable, right_kept) = match kind {
                JoinKind::Inner | JoinKind::Cross => (false, false, true),
                JoinKind::Left => (false, true, true),
                JoinKind::Right => (true, false, true),
                JoinKind::Full => (true, true, true),
                JoinKind::Semi | JoinKind::Anti => (false, false, false),
            };
            let mut columns = columns_of(left);
            // A semi or anti join keeps only the left side's columns.
            let mut right = if right_kept {
                after_left_scans(&columns, columns_of(right))
            } else {
                Vec::new()
            };
            for (side, nullable) in [(&mut columns, left_nullable), (&mut right, right_nullable)] {
                if nullable {
                    for column in side.iter_mut() {
                        column.lineage = None;
                    }
                }
            }
            columns.extend(right);
            columns
        }
        SetOp { left, right, .. } => agreed(&[columns_of(left), columns_of(right)]),
        Concat { children } => agreed(&children.iter().map(columns_of).collect::<Vec<_>>()),
        TimeRangeCover { levels, .. } => agreed(&levels.iter().map(columns_of).collect::<Vec<_>>()),
        SQLWindowFunc { child, .. } => {
            let mut columns = columns_of(child);
            columns.push(ColumnProperties::default());
            columns
        }
        // The output side's columns (the left's; the right's, the "many"
        // side, for `group_right`), its value computed per the operator,
        // then the right side's labels the match adds. A matched label has
        // equal values on both sides, so it takes the output side's lineage
        // and sign; `or`, a union, keeps what both sides agree on (a label
        // one side lacks is computed). A label
        // `group_left(...)` names comes from the right ("one") side and one
        // `group_right(...)` names from the left, overwriting a column of
        // that name. Each output series pairs a series of the output side
        // with one of the "one" side, as a join pairs rows, so the "one"
        // side's columns move past the output side's scans
        // ([`after_left_scans`]): a label of each side, of one metric, can
        // pair values no one series holds.
        BinaryOp {
            operator,
            return_bool,
            lhs,
            rhs,
        } => {
            let grouping = operator
                .vector_match
                .as_ref()
                .and_then(|m| m.grouping.as_ref());
            let (left, right) = match grouping.map(|grouping| &grouping.side) {
                None => (columns_of(lhs), columns_of(rhs)),
                Some(GroupSide::Left) => {
                    let left = columns_of(lhs);
                    let right = after_left_scans(&left, columns_of(rhs));
                    (left, right)
                }
                Some(GroupSide::Right) => {
                    let right = columns_of(rhs);
                    (after_left_scans(&right, columns_of(lhs)), right)
                }
            };
            let named = |input: &Input<'_>, columns: &[ColumnProperties], name: &str| {
                input
                    .schema()
                    .column_id(name)
                    .and_then(|column| columns.get(column).cloned())
                    .unwrap_or_default()
            };
            let output_side_is_right =
                grouping.is_some_and(|grouping| grouping.side == GroupSide::Right);
            let is_or = matches!(operator.kind, BinaryOpKind::Set(PromQLVectorSetOpKind::Or));
            let mut columns: Vec<ColumnProperties> = lhs
                .schema()
                .fields
                .iter()
                .enumerate()
                .map(|(column, field)| {
                    let from_right = || named(rhs, &right, &field.name);
                    if output_side_is_right {
                        from_right()
                    } else if is_or {
                        left[column].clone().agreed_with(&from_right())
                    } else {
                        left[column].clone()
                    }
                })
                .collect();
            if let Ok(value) = resolve_column_ref(&ColumnRef::SampleValue, lhs.schema()) {
                let left_sign = left[value].sign;
                let right_sign = resolve_column_ref(&ColumnRef::SampleValue, rhs.schema())
                    .ok()
                    .and_then(|column| right.get(column))
                    .map_or(Unknown, |column| column.sign);
                columns[value] = ColumnProperties::computed(match &operator.kind {
                    // `a > bool b` is 0 or 1.
                    BinaryOpKind::Compare(_) if *return_bool => NonNegative,
                    // A filter keeps the left side's values.
                    BinaryOpKind::Compare(_)
                    | BinaryOpKind::Set(
                        PromQLVectorSetOpKind::And | PromQLVectorSetOpKind::Unless,
                    ) => left_sign,
                    BinaryOpKind::Set(PromQLVectorSetOpKind::Or) => agree(left_sign, right_sign),
                    BinaryOpKind::CompareBool(_) => NonNegative,
                    BinaryOpKind::Arithmetic(op) => arithmetic_sign(op, left_sign, right_sign),
                });
            }
            // Under `or` a label only the right side has is null on the left
            // side's rows: computed, like a label only the left side has.
            let added = output.fields.get(columns.len()..).unwrap_or_default();
            columns.extend(added.iter().map(|field| {
                if is_or {
                    ColumnProperties::default()
                } else {
                    named(rhs, &right, &field.name)
                }
            }));
            columns.truncate(output.fields.len());
            if let Some(grouping) = grouping {
                let (one_side, one_side_columns) = match grouping.side {
                    GroupSide::Left => (rhs, &right),
                    GroupSide::Right => (lhs, &left),
                };
                for label in &grouping.labels {
                    if let Some(column) = output.column_id(label) {
                        columns[column] = named(one_side, one_side_columns, label);
                    }
                }
            }
            columns
        }
    }
}

fn asap_columns(op: &ASAPOp<Input<'_>>, output: &Schema) -> Vec<ColumnProperties> {
    use ASAPOp::*;
    match op {
        SummaryAgg {
            child,
            summary_type,
            input,
            reduction,
            ..
        } => state_columns(child, summary_type, input, reduction)
            .map_or_else(|| all_computed(output.fields.len()), |(_, columns)| columns),
        // The build's layout without its own time column, after the
        // computed `window_end` (column 0).
        SummaryTumblingWindowChain {
            child,
            summary_type,
            input,
            reduction,
            ..
        } => match state_columns(child, summary_type, input, reduction) {
            Some((build, mut columns)) => {
                if let Some(time) = build.time_index {
                    columns.remove(time);
                }
                columns.insert(0, ColumnProperties::default());
                columns
            }
            None => all_computed(output.fields.len()),
        },
        // The narrower chain's windows merged: its columns.
        SummaryMergeWindows { child, .. } => columns_of(child),
        SummaryMerge { children, group_by } => {
            // The windows a `TimeRange` over a chain selects merge into the
            // chain's build over that range.
            if let (None, [child]) = (group_by, children.as_slice()) {
                if let Some(SummaryTumblingWindowChain {
                    child,
                    summary_type,
                    input,
                    reduction,
                    ..
                }) = summary_build(child)
                {
                    return state_columns(&child, &summary_type, &input, &reduction)
                        .map_or_else(|| all_computed(output.fields.len()), |(_, columns)| columns);
                }
            }
            let merged = agreed(&children.iter().map(columns_of).collect::<Vec<_>>());
            match group_by {
                None => merged,
                // The keys copied; the state, merged across the inputs'
                // groups, computed with the sign they agree on.
                Some(keys) => {
                    let column_at = |column: usize| merged.get(column).cloned().unwrap_or_default();
                    let state = children[0]
                        .schema()
                        .fields
                        .iter()
                        .position(|field| !field.is_plain())
                        .map(|state| ColumnProperties::computed(column_at(state).sign));
                    keys.iter()
                        .map(|&key| column_at(key))
                        .chain(state)
                        .collect()
                }
            }
        }
        SummaryEstimate {
            summary_input,
            query,
        } => readout_columns(summary_input, output, |state, summary_type| match query {
            SketchStatistic::Cardinality
            | SketchStatistic::FrequencyL2
            | SketchStatistic::FrequencyEntropy
            | SketchStatistic::Rank { .. }
            | SketchStatistic::GSum
            | SketchStatistic::Membership { .. } => NonNegative,
            SketchStatistic::Quantile { q } => quantile_sign(*q, state),
            // A count read from a state whose counts may flip the weights'
            // sign has none.
            SketchStatistic::PointCount { .. }
            | SketchStatistic::TopK { .. }
            | SketchStatistic::PartialKeySum { .. }
                if SummaryTypeCapability::point_counts_may_flip_sign(summary_type) =>
            {
                Unknown
            }
            // A key's count is the sum of its weights.
            SketchStatistic::PointCount { .. }
            | SketchStatistic::TopK { .. }
            | SketchStatistic::PartialKeySum { .. } => sign_of_sum(state),
            SketchStatistic::Sample => state,
        }),
        // The finalized value has the sign of the aggregate the accumulator
        // computes, over values of the state's recorded sign: a rate over
        // non-positive samples (-5 then -3: +2; -3 then -5: a reset, -5)
        // has none, a count is non-negative and a minimum keeps its sign.
        FinalizeExactAccumulator {
            child,
            counter_readout,
        } => readout_columns(child, output, |state, summary_type| match summary_type {
            FieldDataType::ExactAggregate(kind, _) => kind
                .measure(None, *counter_readout)
                .map_or(Unknown, |measure| measure_sign(&measure, state)),
            FieldDataType::SummarySample(kind, params) => sampling_finalized_sign(kind, params),
            FieldDataType::Wavelet(kind, params) => wavelet_finalized_sign(kind, params),
            FieldDataType::StatModel(kind, params) => stat_model_finalized_sign(kind, params),
            FieldDataType::Plain(_) | FieldDataType::Sketch(_) => Unknown,
        }),
        MaintainPopulation { child, .. } => columns_of(child),
        EvaluatePopulation { child, .. } if output == child.schema() => columns_of(child),
        // A per-binding readout copies its binding rows' columns, then
        // computes its estimate.
        SummaryJoin { outer, .. } => {
            let mut columns = columns_of(outer);
            columns.extend(all_computed(output.fields.len() - columns.len()));
            columns
        }
        EvaluatePopulation { .. }
        | SummarySubtract { .. }
        | SummaryDelete { .. }
        | Extension { .. } => all_computed(output.fields.len()),
    }
}

/// The columns of `cols`, a `Project` over `child`: lineage by
/// [`project_lineage`], sign by [`expression_sign`].
fn project_columns<C: OperatorInput>(
    cols: &[ProjectItem<C>],
    child: &Input<'_>,
) -> Vec<ColumnProperties> {
    let input = child.group_properties();
    let input_lineage: Vec<Option<ColumnLineage>> =
        input.column_lineage.iter().cloned().map(Some).collect();
    project_lineage(cols, &input_lineage)
        .into_iter()
        .zip(cols)
        .map(|(lineage, item)| ColumnProperties {
            lineage,
            sign: expression_sign(&item.expr, &input.column_signs, &input.schema),
        })
        .collect()
}

/// The lineage of the output columns of `cols`, a `Project` over input
/// columns of lineage `input` (`None`: computed by the group being
/// derived): a column item, renamed or not, copies its input column's; an
/// expression item is `None`, computed by the `Project`'s group.
pub(super) fn project_lineage<C>(
    cols: &[ProjectItem<C>],
    input: &[Option<ColumnLineage>],
) -> Vec<Option<ColumnLineage>> {
    cols.iter()
        .map(|item| match item.expr {
            ScalarExpr::Column(column) => input.get(column).cloned().flatten(),
            ScalarExpr::Literal(_)
            | ScalarExpr::Negative { .. }
            | ScalarExpr::Compare { .. }
            | ScalarExpr::BoolAnd(_)
            | ScalarExpr::BoolOr(_)
            | ScalarExpr::Not(_)
            | ScalarExpr::IsNull(_)
            | ScalarExpr::IsNotNull(_)
            | ScalarExpr::Cast { .. }
            | ScalarExpr::InList { .. }
            | ScalarExpr::FunctionCall { .. }
            | ScalarExpr::Arithmetic { .. }
            | ScalarExpr::Case { .. }
            | ScalarExpr::CurrentTimestamp
            | ScalarExpr::EvalTimestamp
            | ScalarExpr::QueryParameter { .. }
            | ScalarExpr::PromqlScalarFromVector(_)
            | ScalarExpr::ScalarSubquery(_)
            | ScalarExpr::Exists { .. }
            | ScalarExpr::InSubquery { .. } => None,
        })
        .collect()
}

/// The sign of `expr` over input columns of signs `input` and schema
/// `schema`: `abs` is non-negative, a negation flips its operand's sign, a
/// cast keeps it, a numeric literal has its own, and arithmetic follows
/// [`arithmetic_sign`], each as far as the result's type can hold the sign
/// ([`sign_in_type`]); any other expression is `Unknown`.
fn expression_sign<C: OperatorInput>(
    expr: &ScalarExpr<C>,
    input: &[ValueSign],
    schema: &Schema,
) -> ValueSign {
    let sign_of = |operand: &ScalarExpr<C>| expression_sign(operand, input, schema);
    let in_result_type = |sign: ValueSign| match expr.scalar_type(schema) {
        Ok((dtype, _)) => sign_in_type(sign, &dtype),
        Err(_) => Unknown,
    };
    match expr {
        ScalarExpr::Column(column) => input.get(*column).copied().unwrap_or(Unknown),
        ScalarExpr::Literal(ScalarValue::Float64(value)) => sign_of_number(*value),
        ScalarExpr::Literal(ScalarValue::Int64(value)) => sign_of_number(*value as f64),
        ScalarExpr::Negative { expr, .. } => in_result_type(flipped(sign_of(expr))),
        ScalarExpr::Cast { expr, .. } => in_result_type(sign_of(expr)),
        ScalarExpr::Arithmetic {
            op, left, right, ..
        } => in_result_type(arithmetic_sign(op, sign_of(left), sign_of(right))),
        // PromQL's `abs(v)` lowers to `promql_abs`, SQL's to `abs`.
        ScalarExpr::FunctionCall { name, .. }
            if name.eq_ignore_ascii_case("abs") || name == "promql_abs" =>
        {
            NonNegative
        }
        ScalarExpr::Literal(_)
        | ScalarExpr::Compare { .. }
        | ScalarExpr::BoolAnd(_)
        | ScalarExpr::BoolOr(_)
        | ScalarExpr::Not(_)
        | ScalarExpr::IsNull(_)
        | ScalarExpr::IsNotNull(_)
        | ScalarExpr::InList { .. }
        | ScalarExpr::FunctionCall { .. }
        | ScalarExpr::Case { .. }
        | ScalarExpr::CurrentTimestamp
        | ScalarExpr::EvalTimestamp
        | ScalarExpr::QueryParameter { .. }
        | ScalarExpr::PromqlScalarFromVector(_)
        | ScalarExpr::ScalarSubquery(_)
        | ScalarExpr::Exists { .. }
        | ScalarExpr::InSubquery { .. } => Unknown,
    }
}

/// What a computed value of `sign` keeps of it as a `dtype`: an integer
/// has no negative zero, so an integer known only to be at most zero may
/// be 0, which counts as `+0.0`: `-bytes` over `bytes` 0, or -0.5 cast to
/// an integer. A type that is not a number has no sign.
fn sign_in_type(sign: ValueSign, dtype: &DataType) -> ValueSign {
    match dtype {
        DataType::Float64 => sign,
        DataType::Int64 => match sign {
            NonNegative => NonNegative,
            NonPositive | Unknown => Unknown,
        },
        DataType::Null
        | DataType::Utf8
        | DataType::Bool
        | DataType::Timestamp
        | DataType::Interval
        | DataType::Date
        | DataType::List { .. }
        | DataType::Struct { .. }
        | DataType::Map { .. } => Unknown,
    }
}

/// An aggregate's, by where each output column comes from
/// ([`aggregate_output`]): a kept input column is copied, a measure's
/// value is computed with [`measure_sign`] of its input column's sign, and
/// a label a measure adds is computed with no sign.
fn aggregate_columns(
    child: &Input<'_>,
    reduction: &Reduction,
    measures: &[AggIntent],
    output: &Schema,
) -> Vec<ColumnProperties> {
    let Ok((_, sources)) = aggregate_output(child.schema(), reduction, measures, &[]) else {
        return all_computed(output.fields.len());
    };
    columns_from_sources(child, &sources, |index, input| {
        measure_sign(&measures[index], input)
    })
}

/// Each output column from `sources`: an input column is copied, measure
/// `index` is computed with `measure(index, the sign of its input
/// column)`, and an added label is computed with no sign.
fn columns_from_sources(
    child: &Input<'_>,
    sources: &[OutputColumnSource],
    measure: impl Fn(usize, ValueSign) -> ValueSign,
) -> Vec<ColumnProperties> {
    let input = columns_of(child);
    let column_at = |column: Option<usize>| {
        column
            .and_then(|column| input.get(column).cloned())
            .unwrap_or_default()
    };
    sources
        .iter()
        .map(|source| match source {
            OutputColumnSource::InputColumn(column) => column_at(Some(*column)),
            OutputColumnSource::Measure {
                index,
                input_column,
            } => ColumnProperties::computed(measure(*index, column_at(*input_column).sign)),
            OutputColumnSource::ComputedLabel => ColumnProperties::default(),
        })
        .collect()
}

/// The sign of `measure`'s value over an input value of sign `input`.
fn measure_sign(measure: &AggIntent, input: ValueSign) -> ValueSign {
    use AggIntent::*;
    match measure {
        Count
        | Cardinality { .. }
        | CountValues { .. }
        | Changes
        | Resets
        | Group
        | Absent { .. }
        | AbsentOverTime
        | PresentOverTime
        | StdDev { .. }
        | Variance { .. }
        | FrequencyL2 { .. }
        | FrequencyEntropy { .. }
        | Math(asap_types::ir::operator::MathFunc::Abs) => NonNegative,
        Sum { .. } | Avg { .. } => sign_of_sum(input),
        Min { .. } | Max { .. } | LastOverTime | FirstOverTime => input,
        Quantile { q, .. } => match q {
            Slot::Value(q) => quantile_sign(*q, input),
            Slot::FreeVariable(_) => Unknown,
        },
        // A counter's rate and increase are non-negative; over a value of
        // another sign a decrease reads as a reset, so no sign is known.
        Rate | IRate | Increase if input == NonNegative => NonNegative,
        PearsonCorr { .. }
        | TopK { .. }
        | Rate
        | IRate
        | Increase
        | Delta
        | IDelta
        | Deriv
        | PredictLinear { .. }
        | DoubleExpSmoothing { .. }
        | HistogramCount
        | HistogramSum
        | HistogramAvg
        | HistogramStdDev
        | HistogramStdVar
        | HistogramFraction { .. }
        | HistogramQuantile { .. }
        | Math(_)
        | TimeFn(_)
        | MadOverTime
        | TsOfMinOverTime
        | TsOfMaxOverTime
        | TsOfFirstOverTime
        | TsOfLastOverTime
        | Extension { .. } => Unknown,
    }
}

/// The sign of a sum (or an average) of any number of values of sign
/// `input`: a sum also adds a `+0.0` (its start value or its rounding
/// compensation, as in Prometheus), so a sum of only `-0.0` is `+0.0`, and
/// a sum of non-positive values has no known sign.
fn sign_of_sum(input: ValueSign) -> ValueSign {
    match input {
        NonNegative => NonNegative,
        NonPositive | Unknown => Unknown,
    }
}

/// A summary state's schema and columns, in its layout
/// ([`summary_agg_layout`]): its key columns copy their input's and its
/// state column is computed and records the sign of the values it is
/// updated with; `None` when the layout does not derive.
fn state_columns(
    child: &Input<'_>,
    summary_type: &FieldDataType,
    update: &SummaryUpdate,
    reduction: &Reduction,
) -> Option<(Schema, Vec<ColumnProperties>)> {
    let (schema, sources) = summary_agg_layout(child.schema(), summary_type, reduction).ok()?;
    let updated_with = match &update.weight {
        SummaryInputExpr::Column(column) => resolve_column_ref(column, child.schema())
            .ok()
            .and_then(|column| child.group_properties().column_signs.get(column).copied())
            .unwrap_or(Unknown),
        SummaryInputExpr::Constant(value) => sign_of_number(*value),
        SummaryInputExpr::Tuple(_) | SummaryInputExpr::EntityIdentity(_) => Unknown,
    };
    let columns = columns_from_sources(child, &sources, |_, _| updated_with);
    Some((schema, columns))
}

/// The sign of a value finalized from a sampling summary's state: unknown
/// until one is built.
fn sampling_finalized_sign(_kind: &SamplingKind, _params: &SamplingParams) -> ValueSign {
    // TODO: implement when an executor builds sampling summaries.
    Unknown
}

/// The sign of a value finalized from a wavelet summary's state: unknown
/// until one is built.
fn wavelet_finalized_sign(_kind: &WaveletKind, _params: &WaveletParams) -> ValueSign {
    // TODO: implement when an executor builds wavelet summaries.
    Unknown
}

/// The sign of a value finalized from a statistical-model summary's state:
/// unknown until one is built.
fn stat_model_finalized_sign(_kind: &StatModelKind, _params: &StatModelParams) -> ValueSign {
    // TODO: implement when an executor builds statistical-model summaries.
    Unknown
}

/// A readout of summary state: the state's plain columns are copied in
/// place, and the value read out is computed, with `value(the state's
/// recorded sign, the state column's type)`. All computed with no sign
/// when the output does not keep the state's layout (a top-k's rows).
fn readout_columns(
    state: &Input<'_>,
    output: &Schema,
    value: impl Fn(ValueSign, &FieldDataType) -> ValueSign,
) -> Vec<ColumnProperties> {
    let input = state.schema();
    if input.fields.len() != output.fields.len() {
        return all_computed(output.fields.len());
    }
    columns_of(state)
        .into_iter()
        .zip(&input.fields)
        .map(|(column, field)| {
            if field.is_plain() {
                column
            } else {
                ColumnProperties::computed(value(column.sign, &field.dtype))
            }
        })
        .collect()
}

/// The sign of `left op right`: a sum of two values of one sign has that
/// sign; a product or quotient of two values of one sign is non-negative,
/// of opposite signs non-positive; any other operator, or an operand of
/// unknown sign, gives `Unknown`. PromQL's vector arithmetic and scalar
/// expressions both read it.
fn arithmetic_sign(op: &ArithmeticOpKind, left: ValueSign, right: ValueSign) -> ValueSign {
    match (op, left, right) {
        (ArithmeticOpKind::Add, NonNegative, NonNegative) => NonNegative,
        (ArithmeticOpKind::Add, NonPositive, NonPositive) => NonPositive,
        (ArithmeticOpKind::Mul | ArithmeticOpKind::Div, NonNegative, NonNegative)
        | (ArithmeticOpKind::Mul | ArithmeticOpKind::Div, NonPositive, NonPositive) => NonNegative,
        (ArithmeticOpKind::Mul | ArithmeticOpKind::Div, NonNegative, NonPositive)
        | (ArithmeticOpKind::Mul | ArithmeticOpKind::Div, NonPositive, NonNegative) => NonPositive,
        _ => Unknown,
    }
}

/// A quantile's sign: the input's for 0 ≤ q ≤ 1; PromQL gives ±Inf
/// outside it, so `Unknown`.
fn quantile_sign(q: f64, input: ValueSign) -> ValueSign {
    if (0.0..=1.0).contains(&q) {
        input
    } else {
        Unknown
    }
}

/// Per column, what all inputs agree on ([`ColumnProperties::agreed_with`]).
fn agreed(inputs: &[Vec<ColumnProperties>]) -> Vec<ColumnProperties> {
    let Some((first, rest)) = inputs.split_first() else {
        return Vec::new();
    };
    first
        .iter()
        .enumerate()
        .map(|(column, properties)| {
            rest.iter().fold(properties.clone(), |agreed, other| {
                agreed.agreed_with(&other.get(column).cloned().unwrap_or_default())
            })
        })
        .collect()
}

fn agree(left: ValueSign, right: ValueSign) -> ValueSign {
    if left == right {
        left
    } else {
        Unknown
    }
}

fn flipped(sign: ValueSign) -> ValueSign {
    match sign {
        NonNegative => NonPositive,
        NonPositive => NonNegative,
        Unknown => Unknown,
    }
}

/// The sign of a number: its sign bit; `Unknown` for NaN.
fn sign_of_number(value: f64) -> ValueSign {
    if value.is_nan() {
        Unknown
    } else if value.is_sign_negative() {
        NonPositive
    } else {
        NonNegative
    }
}
