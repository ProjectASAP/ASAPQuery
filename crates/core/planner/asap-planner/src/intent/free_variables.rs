//! Lowering an intent with its free variables in the IR ([`lower_intents_with_free_variables`]):
//! each row free variable becomes a semi- or anti-join with a `FreeVariableRelation` leaf.
//! No query parameter is left in the result.
//!
//! Each query's text is written with its free variables as query parameters
//! (`host IN ($1)`, `count(*) > $2`), lowered to IR, then rewritten:
//! parameter `$n` is found by its number, never by a value. A conjunct
//! comparing with a parameter becomes a join where the conjunct stood:
//! above a `Scan` whose predicates held it, in place of a `Filter`
//! conjunct, or above an `Aggregate` whose `HAVING` held it; a join below a
//! window moves above it. A weighted choice stays one query per
//! alternative (`q3#0`, `q3#1`), each with its own row free variables.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use asap_frontend_sil::sql_without_order_by_and_limit;
use asap_frontend_sil::{FreeVariablePosition, Intent, IntentQuery};
use asap_frontend_sql::lower_sql;
use asap_stage0_memo::memo_of_queries;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::free_variable_join_commutes_with_window;
use asap_types::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{
    ExprSemantics, FreeVariableId, NonASAPOp, Operator, OperatorNode, Predicate, QueryRoot,
    ScalarExpr,
};
use asap_types::workload::{
    DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource, GroupLatencyBound,
    PlanningWorkload, QueryLanguage, QueryRequirements, QueryWorkload,
};

use super::{
    binder_column, binds_heaviest_values, named_alternative, program_language,
    promql_lowering_workload, repeating_entry, top_k_parts, IntentError, IntentPlanningOptions,
    IntentRound, IntentRoundQuery,
};
use crate::{PlanError, SqlCatalog};
use asap_types::workload::parsed_workload::ParsedWorkload;

/// The intents lowered with their free variables in the IR: the workload
/// `plan_intents` plans, and how a data plane runs it in rounds.
#[derive(Debug, Clone)]
pub struct IntentsWithFreeVariables {
    /// One entry per planned query (each alternative of a choice), its
    /// text with query parameters (`host IN ($1)`), on its clock's
    /// interval at its requested fraction, with its requirements, and its
    /// root lowered with its free variables (`roots()[i]` answers entry `i`);
    /// `query_workload().free_variables` is the free variable table, `data_workload()` the
    /// data.
    pub parsed: ParsedWorkload,
    pub intent_rounds: Vec<IntentRound>,
}

/// The variable a free variable id names: `Y` of `triage.Y` and of `ddos.Y#1`.
pub(super) fn variable_of(id: &FreeVariableId) -> &str {
    let name = id.0.split_once('.').map_or(id.0.as_str(), |(_, name)| name);
    name.split_once('#').map_or(name, |(variable, _)| variable)
}

/// What a reader of one variable needs of its binder: the binder's entry,
/// the most rows one round returns (`None`: unknown), the variable's column
/// in the plan's result (its position, name and type), whether it holds
/// its column's heaviest values, and the fraction of its clock's rounds the
/// binder is requested in.
struct BinderFacts {
    query_index: usize,
    /// The most distinct values the binder's column holds: the planner's
    /// bound on the binder's rows (Stage 0's $n_q$), or the column's
    /// declared distinct values, the smaller known. `None` when neither
    /// bounds it.
    max_rows: Option<u64>,
    /// `KEYS ~n`: the rows the binder is expected to return, an estimate
    /// only cost reads.
    expected_rows: Option<u64>,
    output_position: usize,
    column_name: String,
    column_type: Option<DataType>,
    holds_heaviest_values: bool,
    requested_fraction: f64,
    /// The named choice (`W`) and alternative the binder is one of, if
    /// any: its readers take the same alternative, and read a free variable of
    /// their own per alternative (`ddos.U#0`).
    named_choice: Option<(String, usize)>,
}

/// Lower `intents` over `catalog`'s tables and `data`'s facts: each query
/// (each alternative of a choice) in round order, its text with query
/// parameters lowered and each free variable rewritten to a semi- or anti-join with
/// its free variable relation; on its clock's interval, requested at its trigger
/// rate times its upstreams' fraction (the smallest), its requirements
/// carried. A free variable bound by an upstream query holds at most the binder
/// column's distinct values the planner can bound (Stage 0's $n_q$ of the
/// binder's root, with the free variables declared so far, or the column's declared
/// distinct values, the smaller), and is expected to hold `KEYS ~n`; a
/// free variable the asker binds holds one row. Free variable ids are `{intent}.{variable}`, and
/// `{intent}.{variable}#{i}` when an alternative `i` of a named choice binds
/// it (each alternative binds its own rows).
pub async fn lower_intents_with_free_variables(
    intents: &[Intent],
    catalog: &SqlCatalog,
    data: &DataWorkload,
    options: &IntentPlanningOptions,
) -> Result<IntentsWithFreeVariables, IntentError> {
    // A query with a choice is overridden by its written id (`q3` for
    // `q3#0`, `q3#1`).
    let written_id = |query: &IntentQuery| -> String {
        query.exclusive_choice.as_ref().map_or_else(
            || query.query_id.clone(),
            |choice| choice.choice_query_id.clone(),
        )
    };
    let language = program_language(intents)?;
    let mut promql = promql_lowering_workload(data);
    for (query_id, rate) in &options.trigger_rate_overrides {
        let reads_a_variable = intents
            .iter()
            .flat_map(|intent| &intent.queries)
            .any(|query| &written_id(query) == query_id && !query.free_variables.is_empty());
        if !reads_a_variable || !(*rate > 0.0 && *rate <= 1.0) {
            return Err(IntentError::InvalidRateOverride(format!(
                "{query_id}: {rate} (a query of the intent reading a variable, a rate in (0, 1])"
            )));
        }
    }
    let mut entries = Vec::new();
    let mut roots = Vec::new();
    let mut free_variable_table: Vec<FreeVariable> = Vec::new();
    let mut intent_rounds = Vec::new();
    let mut group_latency_bounds = Vec::new();
    for intent in intents {
        // Each variable's binder, by variable name and the alternative of
        // the named choice it binds under (`None` for none): `q3#1` reads
        // `$U` from `q1#1`.
        let mut binders: BTreeMap<(String, Option<usize>), BinderFacts> = BTreeMap::new();
        let mut queries = Vec::new();
        for query in &intent.queries {
            let query_id = query.query_id.clone();
            let alternative = named_alternative(query);
            let binder_of = |variable: &str| {
                binders
                    .get(&(variable.to_string(), alternative))
                    .or_else(|| binders.get(&(variable.to_string(), None)))
            };
            let own_rate = options
                .trigger_rate_overrides
                .get(&written_id(query))
                .copied()
                .unwrap_or(query.trigger_rate);
            // Dependents of one upstream fire together, so the smallest
            // upstream fraction bounds a query's; an alternative of a choice
            // is asked at its probability of that. An upstream that is the
            // same alternative of the same named choice runs only in the
            // rounds taking it, so its fraction counts given the
            // alternative: `q3#0` reading `q1#0` (0.6) and `q5` (0.5) is
            // 0.6 × min(0.6 / 0.6, 0.5) = 0.3.
            let (choice_probability, choice_variable) = query
                .exclusive_choice
                .as_ref()
                .map_or((1.0, None), |choice| {
                    (choice.probability, choice.choice_variable.as_ref())
                });
            let requested_fraction = own_rate
                * choice_probability
                * query
                    .input_variables()
                    .into_iter()
                    .filter_map(binder_of)
                    .map(|binder| match (choice_variable, &binder.named_choice) {
                        (Some(variable), Some((bound, _))) if bound == variable => {
                            binder.requested_fraction / choice_probability
                        }
                        _ => binder.requested_fraction,
                    })
                    .fold(1.0, f64::min);
            let interval_ms = u32::try_from(query.round_interval_ms).map_err(|_| {
                IntentError::IntervalTooLong {
                    query_id: query_id.clone(),
                    round_interval_ms: query.round_interval_ms,
                }
            })?;
            let (text, parameters) = query.text_with_query_parameters();
            let with_parameters =
                super::lower_query_text(query, &text, catalog, &mut promql).await?;
            // Its row free variables, one per variable, in the order of their first
            // parameter.
            let mut variables: Vec<&String> = Vec::new();
            for variable in &parameters {
                if !variables.contains(&variable) {
                    variables.push(variable);
                }
            }
            let parameter_types = parameter_types(&with_parameters);
            let unsupported = |reason: String| IntentError::UnsupportedFreeVariableShape {
                query_id: query_id.clone(),
                reason,
            };
            let mut row_free_variables = Vec::new();
            for variable in &variables {
                let binder = binder_of(variable);
                let max_rows = match binder {
                    Some(binder) => {
                        binder
                            .max_rows
                            .ok_or_else(|| IntentError::BindingSizeUnknown {
                                variable: variable.to_string(),
                            })?
                    }
                    // Bound by the asker: one row at each ask.
                    None => 1,
                };
                // `KEYS ~n` above the bound expects the bound.
                let expected_rows = match binder {
                    Some(binder) => binder.expected_rows.map(|rows| rows.min(max_rows)),
                    None => Some(1),
                };
                let compared = query.free_variables.iter().any(|free_variable| {
                    &free_variable.variable == *variable
                        && free_variable.position == FreeVariablePosition::Comparison
                });
                if compared && max_rows != 1 {
                    return Err(IntentError::ScalarFreeVariableNeedsOneRow {
                        query_id: query_id.clone(),
                        variable: variable.to_string(),
                        values: max_rows,
                    });
                }
                let row_free_variable = match binder {
                    Some(binder) => RowFreeVariable {
                        id: FreeVariableId::new(match &binder.named_choice {
                            Some((_, index)) => format!("{}.{variable}#{index}", intent.name),
                            None => format!("{}.{variable}", intent.name),
                        }),
                        data_type: binder.column_type.clone().ok_or_else(|| {
                            unsupported(format!("${variable}'s binder column is not a plain value"))
                        })?,
                        column: Some(binder.column_name.clone()),
                        bound_by: FreeVariableSource::Upstream {
                            query_index: binder.query_index,
                            output_positions: vec![binder.output_position],
                        },
                        max_rows,
                        expected_rows,
                        holds_heaviest_values: binder.holds_heaviest_values,
                    },
                    None => {
                        let first = parameters
                            .iter()
                            .position(|v| v == *variable)
                            .expect("listed");
                        // A label value set is Utf8; SQL inferred the type of
                        // a parameter from the expression it is compared with.
                        let data_type = match query.language {
                            QueryLanguage::PromQL => Some(DataType::Utf8),
                            _ => parameter_types.get(&(first + 1)).cloned(),
                        };
                        RowFreeVariable {
                            id: FreeVariableId::new(format!("{}.{variable}", intent.name)),
                            data_type: data_type.ok_or_else(|| {
                                unsupported(format!("${variable}'s type is not inferred"))
                            })?,
                            column: None,
                            bound_by: FreeVariableSource::Asker,
                            max_rows,
                            expected_rows,
                            holds_heaviest_values: false,
                        }
                    }
                };
                row_free_variables.push(row_free_variable);
            }
            // Parameter `$n`'s free variable is
            // `row_free_variables[free_variable_of_parameter[n - 1]]`.
            let free_variable_of_parameter: Vec<usize> = parameters
                .iter()
                .map(|variable| {
                    variables
                        .iter()
                        .position(|v| *v == variable)
                        .expect("listed")
                })
                .collect();
            let root = rewrite(
                &with_parameters,
                &mut QueryRowFreeVariables {
                    free_variables: &mut row_free_variables,
                    free_variable_of_parameter: &free_variable_of_parameter,
                },
                &mut HashMap::new(),
            )
            .map_err(unsupported)?;
            if holds_a_parameter(&root) {
                return Err(unsupported(
                    "a free variable stands where no semi-join can replace it: under OR or NOT, or \
                     outside a WHERE or HAVING conjunct"
                        .to_string(),
                ));
            }
            let mut free_variables_read = Vec::new();
            for row_free_variable in &row_free_variables {
                let free_variable = row_free_variable.declaration();
                match free_variable_table
                    .iter()
                    .find(|declared| declared.id == free_variable.id)
                {
                    Some(declared) if *declared != free_variable => {
                        return Err(unsupported(format!(
                            "free variable {} is declared differently by two queries",
                            free_variable.id.0
                        )))
                    }
                    Some(_) => {}
                    None => free_variable_table.push(free_variable.clone()),
                }
                free_variables_read.push(free_variable.id);
            }
            let query_index = entries.len();
            if query.output_variables.iter().any(Option::is_some) {
                let memo = memo_of_queries(
                    &[QueryRoot::Operator(root.clone())],
                    &[None],
                    data,
                    &free_variable_table,
                )
                .ok();
                // The most distinct values the binder's column
                // `output_position` holds (see `BinderFacts::max_rows`).
                let max_rows = |output_position: usize| {
                    let memo = memo.as_ref()?;
                    let QueryRoot::Operator(root_group) = &memo.queries()[0].root else {
                        return None;
                    };
                    [
                        memo.queries()[0].number_of_values_per_query_evaluation,
                        memo.declared_distinct_values(*root_group, output_position),
                    ]
                    .into_iter()
                    .flatten()
                    .min()
                };
                let promql = query.language == QueryLanguage::PromQL;
                let names = match promql {
                    true => Vec::new(),
                    false => query.result_column_names(),
                };
                // The binder's columns are found in its root with query
                // parameters, whose top-k (if any) is the written one. A
                // top-k result keeps no select aliases; the query unranked
                // (same select list over the same inner aggregate) gives
                // them.
                let unranked = match top_k_parts(&with_parameters) {
                    Some(_) if !promql => {
                        lower_sql(&sql_without_order_by_and_limit(&text), catalog)
                            .await
                            .ok()
                    }
                    _ => None,
                };
                let fields = &with_parameters.schema.fields;
                // A PromQL result has no select list: its label (Utf8)
                // columns, in order, are what binders bind.
                let label_columns: Vec<usize> = (0..fields.len())
                    .filter(|&c| fields[c].plain_dtype() == Some(&DataType::Utf8))
                    .collect();
                for (select_position, variable) in query.output_variables.iter().enumerate() {
                    let Some(variable) = variable else { continue };
                    let output_position = match names.get(select_position).cloned().flatten() {
                        _ if promql => label_columns.get(select_position).copied(),
                        Some(name) => binder_column(&with_parameters, unranked.as_deref(), &name),
                        // An unnamed item is bound only when it is the one
                        // column of a one-item select list (`SELECT max(x)`).
                        None => (names.len() == 1 && fields.len() == 1 && unranked.is_none())
                            .then_some(0),
                    }
                    .ok_or_else(|| IntentError::BindingColumnNotFound {
                        query_id: query_id.clone(),
                        variable: variable.clone(),
                    })?;
                    let field = &fields[output_position];
                    binders.insert(
                        (variable.clone(), alternative),
                        BinderFacts {
                            query_index,
                            max_rows: max_rows(output_position),
                            expected_rows: query.declared_result_rows,
                            output_position,
                            column_name: field.name.clone(),
                            column_type: field.plain_dtype().cloned(),
                            holds_heaviest_values: binds_heaviest_values(
                                &with_parameters,
                                output_position,
                            ),
                            requested_fraction,
                            named_choice: choice_variable.cloned().zip(alternative),
                        },
                    );
                }
            }
            entries.push(repeating_entry(
                text,
                interval_ms,
                (requested_fraction < 1.0).then_some(requested_fraction),
                query.exclusive_choice.as_ref().map(|choice| {
                    match &choice.choice_variable {
                        // One choice of the intent, read by several queries.
                        Some(variable) => (
                            format!("{}.{variable}", intent.name),
                            Some(choice.alternative_index),
                        ),
                        None => (choice.choice_query_id.clone(), None),
                    }
                }),
                QueryRequirements {
                    accuracy: query.accuracy.clone(),
                    max_latency_ms: query.max_latency_ms,
                    exact_bounds: false,
                },
            ));
            roots.push(QueryRoot::Operator(root));
            queries.push(IntentRoundQuery {
                query_id,
                query_index,
                output_variables: query.output_variables.clone(),
                free_variables: free_variables_read,
                accuracy: query.accuracy.clone(),
                max_latency_ms: query.max_latency_ms,
                exclusive_choice: query.exclusive_choice.clone(),
            });
        }
        for bound in &intent.group_latency_bounds {
            group_latency_bounds.push(GroupLatencyBound {
                query_indices: bound
                    .query_ids
                    .iter()
                    .map(|id| {
                        queries
                            .iter()
                            .find(|q: &&IntentRoundQuery| &q.query_id == id)
                            .expect("checked by the parser")
                            .query_index
                    })
                    .collect(),
                max_latency_ms: bound.max_latency_ms,
            });
        }
        // One entry per clock, in the order of their first query; the
        // parser put each group's queries on one clock.
        let mut clocks: Vec<IntentRound> = Vec::new();
        for (query, round_query) in intent.queries.iter().zip(queries) {
            let at = match clocks
                .iter()
                .position(|clock| clock.round_interval_ms == query.round_interval_ms)
            {
                Some(at) => at,
                None => {
                    clocks.push(IntentRound {
                        intent_name: intent.name.clone(),
                        round_interval_ms: query.round_interval_ms,
                        queries: Vec::new(),
                        group_latency_bounds: Vec::new(),
                    });
                    clocks.len() - 1
                }
            };
            clocks[at].queries.push(round_query);
        }
        for bound in &intent.group_latency_bounds {
            let clock = clocks
                .iter_mut()
                .find(|clock| {
                    clock
                        .queries
                        .iter()
                        .any(|q| q.query_id == bound.query_ids[0])
                })
                .expect("checked by the parser");
            clock.group_latency_bounds.push(bound.clone());
        }
        intent_rounds.extend(clocks);
    }
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language,
            query_batch: None,
            repeating_queries: Some(entries),
            group_latency_bounds,
            free_variables: free_variable_table,
        },
        data_workload: Some(data.clone()),
    };
    Ok(IntentsWithFreeVariables {
        parsed: ParsedWorkload::from_roots(workload, roots).map_err(PlanError::from)?,
        intent_rounds,
    })
}

/// A row free variable of one query and what declares it. `column` and `data_type`
/// are the binder's result column's name and type; for a free variable the asker
/// binds, the name of the column it is first compared with (`None` until
/// then) and its first parameter's type. `max_rows` is the most rows its
/// binder returns (one for the asker's).
struct RowFreeVariable {
    id: FreeVariableId,
    data_type: DataType,
    column: Option<String>,
    bound_by: FreeVariableSource,
    max_rows: u64,
    /// `KEYS ~n` (at most `max_rows`); one for the asker's.
    expected_rows: Option<u64>,
    /// Whether the binder's column holds its column's heaviest values
    /// ([`super::binds_heaviest_values`]).
    holds_heaviest_values: bool,
}

impl RowFreeVariable {
    fn schema(&self) -> Schema {
        let name = self.column.clone().unwrap_or_else(|| self.id.0.clone());
        Schema::new(vec![Field::plain(name, self.data_type.clone(), false)])
    }

    /// The free variable relation leaf.
    fn relation(&self) -> Rc<OperatorNode> {
        let schema = self.schema();
        Rc::new(OperatorNode::with_schema(
            Operator::NonASAP(NonASAPOp::FreeVariableRelation {
                id: self.id.clone(),
                schema: schema.clone(),
            }),
            schema,
        ))
    }

    /// The free variable's declaration: a relation of the binder's column, at most
    /// `max_rows` rows; one row for a free variable the asker binds.
    fn declaration(&self) -> FreeVariable {
        FreeVariable {
            id: self.id.clone(),
            domain: FreeVariableDomain::Relation {
                schema: self.schema(),
                max_rows: self.max_rows,
                expected_rows: self.expected_rows,
                holds_heaviest_values: self.holds_heaviest_values,
            },
            bound_by: self.bound_by.clone(),
        }
    }
}

/// The row free variables of one query and the free variable each query parameter reads:
/// parameter `$n` reads `free_variables[free_variable_of_parameter[n - 1]]`.
struct QueryRowFreeVariables<'a> {
    free_variables: &'a mut [RowFreeVariable],
    free_variable_of_parameter: &'a [usize],
}

/// `node` with every conjunct comparing with a query parameter of `free_variables`
/// replaced by a semi- or anti-join with its free variable's relation, each shared
/// node rewritten once.
fn rewrite(
    node: &Rc<OperatorNode>,
    free_variables: &mut QueryRowFreeVariables,
    rewritten: &mut HashMap<*const OperatorNode, Rc<OperatorNode>>,
) -> Result<Rc<OperatorNode>, String> {
    if let Some(done) = rewritten.get(&Rc::as_ptr(node)) {
        return Ok(done.clone());
    }
    let mut failure = None;
    let operator = node.operator.map_children(|child| {
        rewrite(child, free_variables, rewritten).unwrap_or_else(|reason| {
            failure.get_or_insert(reason);
            child.clone()
        })
    });
    if let Some(reason) = failure {
        return Err(reason);
    }
    // A node over a rewritten input derives its schema again (a semi-join
    // drops its input's unique keys), keeping the lowered names.
    let with_schema = |operator: Operator| rederived(operator, &node.schema);
    let result = match operator {
        Operator::NonASAP(NonASAPOp::Scan {
            source,
            predicates,
            schema,
        }) => {
            let (joins, kept) = split(
                predicates
                    .iter()
                    .flat_map(|p| p.0.conjuncts().into_iter().cloned())
                    .collect(),
                &schema,
                free_variables,
            );
            let predicates = match joins.is_empty() {
                true => predicates,
                false => kept.into_iter().map(Predicate).collect(),
            };
            let scan = with_schema(Operator::NonASAP(NonASAPOp::Scan {
                source,
                predicates,
                schema,
            }));
            joined(scan, joins, free_variables.free_variables)?
        }
        Operator::NonASAP(NonASAPOp::Filter { pred, child }) => {
            let (joins, kept) = split(
                pred.0.conjuncts().into_iter().cloned().collect(),
                &child.schema,
                free_variables,
            );
            let joined = joined(child, joins, free_variables.free_variables)?;
            match kept.len() {
                0 => joined,
                _ => with_schema(Operator::NonASAP(NonASAPOp::Filter {
                    pred: Predicate(ScalarExpr::conjunction(kept)),
                    child: joined,
                })),
            }
        }
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction,
            measures,
            output_names,
            filters,
            having: Some(having),
            child,
        }) => {
            let (joins, kept) = split(
                having.0.conjuncts().into_iter().cloned().collect(),
                &node.schema,
                free_variables,
            );
            let aggregate = with_schema(Operator::NonASAP(NonASAPOp::Aggregate {
                reduction,
                measures,
                output_names,
                filters,
                having: (!kept.is_empty()).then(|| Predicate(ScalarExpr::conjunction(kept))),
                child,
            }));
            joined(aggregate, joins, free_variables.free_variables)?
        }
        // A free variable join below a window moves above it, so the window is the
        // one a reader without the free variable has too.
        operator @ Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeShift { .. }) => {
            above_free_variable_joins(operator, node.schema.clone())
        }
        operator => with_schema(operator),
    };
    rewritten.insert(Rc::as_ptr(node), result.clone());
    Ok(result)
}

/// `operator` over its (possibly rewritten) inputs, with its schema derived
/// again, the names of `lowered` (its schema as lowered) kept; `lowered`
/// itself when it does not derive. A semi-join drops its input's unique
/// keys, which every node above it then drops too.
fn rederived(operator: Operator, lowered: &Schema) -> Rc<OperatorNode> {
    let schema = match OperatorNode::new(operator.clone()).map(|node| node.schema) {
        Ok(mut derived) if derived.fields.len() == lowered.fields.len() => {
            for (field, name) in derived.fields.iter_mut().zip(&lowered.fields) {
                field.name = name.name.clone();
            }
            derived
        }
        _ => lowered.clone(),
    };
    Rc::new(OperatorNode::with_schema(operator, schema))
}

/// `window` (a `TimeRange` or `TimeShift` of schema `schema`) with the free variable
/// joins directly below it moved above it: `TimeRange(Semi(x, F))` is
/// `Semi(TimeRange(x), F)`. A semi- or anti-join with a free variable relation only
/// drops rows, by columns the window keeps, and the window only drops or
/// shifts rows by time, so they commute; a join reading the time index
/// stays below.
fn above_free_variable_joins(window: Operator, schema: Schema) -> Rc<OperatorNode> {
    let child = window.children()[0].clone();
    let Some(asap_types::ir::operator::FreeVariableJoin {
        kind,
        pred,
        left,
        right,
    }) = child.non_asap().and_then(NonASAPOp::free_variable_join)
    else {
        return rederived(window, &schema);
    };
    // A shift moves the window as a range does.
    let window_kind = match &window {
        Operator::NonASAP(NonASAPOp::TimeRange { kind, .. }) => *kind,
        _ => asap_types::ir::TimeRangeKind::Range,
    };
    if !free_variable_join_commutes_with_window(&pred.0, &left.schema, window_kind) {
        return rederived(window, &schema);
    }
    let below = above_free_variable_joins(window.map_children(|_| left.clone()), schema);
    // The window keeps every column the join reads, so the join derives
    // over it as it did below it.
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
            kind: kind.clone(),
            pred: pred.clone(),
            left: below,
            right: right.clone(),
        }))
        .expect("a free variable join derives over the window as below it"),
    )
}

/// One conjunct comparing with a query parameter, turned into a join: the
/// parameter's free variable (by index), the join kind, and the comparison, with
/// the relation's column standing where the parameter stood.
struct ParameterJoin {
    free_variable: usize,
    kind: JoinKind,
    /// The expression compared with the parameter, over the left input.
    compared: ScalarExpr,
    /// The parameter's type: the one SQL inferred from `compared`.
    parameter_type: DataType,
    op: CompareOpKind,
    /// Whether the parameter was the left operand (`$T < bytes`).
    free_variable_on_left: bool,
}

/// `exprs`, conjuncts over `input`, split into the ones that compare with
/// one query parameter (`col IN ($n)` or `col op $n`), as joins, and the
/// others. `x NOT IN $Y` also keeps `x IS NOT NULL` when `x` may be NULL:
/// SQL drops such a row, which an anti-join on `x = Y.y` would keep.
fn split(
    exprs: Vec<ScalarExpr>,
    input: &Schema,
    free_variables: &QueryRowFreeVariables,
) -> (Vec<ParameterJoin>, Vec<ScalarExpr>) {
    let mut joins = Vec::new();
    let mut kept = Vec::new();
    for expr in exprs {
        match parameter_join(&expr, free_variables) {
            Some(join) => {
                let nullable = match &join.compared {
                    ScalarExpr::Column(index) => {
                        input.fields.get(*index).is_none_or(|f| f.nullable)
                    }
                    _ => true,
                };
                if join.kind == JoinKind::Anti && nullable {
                    kept.push(ScalarExpr::IsNotNull(Box::new(join.compared.clone())));
                }
                joins.push(join);
            }
            None => kept.push(expr),
        }
    }
    (joins, kept)
}

/// The parameter number and the label of a PromQL label value set,
/// `label=~"$n"`: SIL writes a label free variable so, and refuses a `=~` matcher
/// on `"$<digits>"` written by the user, so the PromQL lowering's regex
/// match on that text is always a parameter. It reads exact membership of
/// the label's value in the free variable's rows, not a regex.
fn promql_label_parameter(expr: &ScalarExpr) -> Option<(usize, &ScalarExpr)> {
    let ScalarExpr::Compare {
        left,
        op: CompareOpKind::Regex,
        right,
        semantics: ExprSemantics::Promql,
    } = expr
    else {
        return None;
    };
    let ScalarExpr::Literal(ScalarValue::Utf8(text)) = right.as_ref() else {
        return None;
    };
    let number = text.strip_prefix('$')?.parse::<usize>().ok()?;
    Some((number, left))
}

/// `expr` as a join when it is `x [NOT] IN ($n)`, `x op $n` (either side)
/// or a PromQL label value set `x=~"$n"`, with `x` holding no parameter;
/// `None` otherwise, which leaves a parameter in the query and the query
/// unsupported.
fn parameter_join(
    expr: &ScalarExpr,
    free_variables: &QueryRowFreeVariables,
) -> Option<ParameterJoin> {
    let free_variable_of = |number: usize| {
        free_variables
            .free_variable_of_parameter
            .get(number.checked_sub(1)?)
            .copied()
    };
    let parameter = |expr: &ScalarExpr| match expr {
        ScalarExpr::QueryParameter { number, data_type } => {
            Some((free_variable_of(*number)?, data_type.clone()))
        }
        _ => None,
    };
    let join =
        |free_variable, parameter_type, compared: &ScalarExpr, op, kind, free_variable_on_left| {
            (!expr_holds_a_parameter(compared)).then(|| ParameterJoin {
                free_variable,
                kind,
                compared: compared.clone(),
                parameter_type,
                op,
                free_variable_on_left,
            })
        };
    if let Some((number, label)) = promql_label_parameter(expr) {
        let free_variable = free_variable_of(number)?;
        return join(
            free_variable,
            DataType::Utf8,
            label,
            CompareOpKind::Eq,
            JoinKind::Semi,
            false,
        );
    }
    match expr {
        ScalarExpr::InList {
            expr: compared,
            list,
            negated,
        } => {
            let [item] = list.as_slice() else {
                return None;
            };
            let (free_variable, parameter_type) = parameter(item)?;
            let kind = match negated {
                true => JoinKind::Anti,
                false => JoinKind::Semi,
            };
            join(
                free_variable,
                parameter_type,
                compared,
                CompareOpKind::Eq,
                kind,
                false,
            )
        }
        ScalarExpr::Compare {
            left, op, right, ..
        } => match (parameter(left), parameter(right)) {
            (None, Some((free_variable, t))) => {
                join(free_variable, t, left, op.clone(), JoinKind::Semi, false)
            }
            (Some((free_variable, t)), None) => {
                join(free_variable, t, right, op.clone(), JoinKind::Semi, true)
            }
            _ => None,
        },
        _ => None,
    }
}

/// `left` under one join per `joins`, innermost first. A free variable whose type
/// differs from its parameter's is compared as SQL would: an Int64 side
/// cast to Float64; any other pair is not supported.
fn joined(
    left: Rc<OperatorNode>,
    joins: Vec<ParameterJoin>,
    free_variables: &mut [RowFreeVariable],
) -> Result<Rc<OperatorNode>, String> {
    joins.into_iter().try_fold(left, |left, join| {
        let free_variable = &mut free_variables[join.free_variable];
        if free_variable.column.is_none() {
            free_variable.column = match &join.compared {
                ScalarExpr::Column(index) => left.schema.fields.get(*index).map(|f| f.name.clone()),
                _ => None,
            };
        }
        let free_variable_type = free_variable.data_type.clone();
        let as_float = |expr: ScalarExpr| ScalarExpr::Cast {
            expr: Box::new(expr),
            to: DataType::Float64,
            try_cast: false,
        };
        let relation_column = ScalarExpr::Column(left.schema.fields.len());
        let (compared, relation_column) = match (&join.parameter_type, &free_variable_type) {
            (a, b) if a == b => (join.compared, relation_column),
            (DataType::Float64, DataType::Int64) => (join.compared, as_float(relation_column)),
            (DataType::Int64, DataType::Float64) => (as_float(join.compared), relation_column),
            (parameter_type, free_variable_type) => {
                return Err(format!(
                    "free variable {} of type {free_variable_type:?} is compared with an expression of type \
                     {parameter_type:?}",
                    free_variable.id.0
                ))
            }
        };
        let (lhs, rhs) = match join.free_variable_on_left {
            true => (relation_column, compared),
            false => (compared, relation_column),
        };
        // The semi-join's own schema (`left`'s, its unique keys kept only
        // when it selects whole states).
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
            kind: join.kind,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(lhs),
                op: join.op,
                right: Box::new(rhs),
                semantics: ExprSemantics::Sql,
            }),
            left,
            right: free_variable.relation(),
        }))
        .map(Rc::new)
        .map_err(|error| error.to_string())
    })
}

/// Whether `expr` or one of its sub-expressions is a query parameter (or
/// a PromQL label value set on one).
fn expr_holds_a_parameter(expr: &ScalarExpr) -> bool {
    matches!(expr, ScalarExpr::QueryParameter { .. })
        || promql_label_parameter(expr).is_some()
        || expr.children().into_iter().any(expr_holds_a_parameter)
}

/// The type of each query parameter in `root`'s tree, by number.
fn parameter_types(root: &Rc<OperatorNode>) -> BTreeMap<usize, DataType> {
    let mut types = BTreeMap::new();
    let mut pending: Vec<&ScalarExpr> = super::scalar_exprs_of(root);
    while let Some(expr) = pending.pop() {
        if let ScalarExpr::QueryParameter { number, data_type } = expr {
            types.insert(*number, data_type.clone());
        }
        pending.extend(expr.children());
    }
    types
}

/// Whether any scalar expression in `root`'s tree still holds a query
/// parameter.
fn holds_a_parameter(root: &Rc<OperatorNode>) -> bool {
    super::scalar_exprs_of(root)
        .into_iter()
        .any(expr_holds_a_parameter)
}

#[cfg(test)]
mod tests {
    use asap_types::ir::operator::arguments::Source;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::TimeRangeKind;
    use asap_types::test_support::free_variables::free_variable_relation;
    use std::time::Duration;

    use super::*;

    /// A free variable join whose predicate reads the time index (`ts = T.t`)
    /// stays below the window: the window would drop rows the join keeps.
    /// One on another column (`host = Y.host`) moves above it.
    #[test]
    fn a_join_reading_the_time_index_stays_below_the_window() {
        let schema = Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("host", DataType::Utf8, false),
            ],
            0,
            vec![],
        );
        let scan = Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
                source: Source::Table {
                    table_ref: "auth".into(),
                },
                predicates: vec![],
                schema: schema.clone(),
            }))
            .unwrap(),
        );
        for (column, relation, moves) in [
            (0, Field::plain("t", DataType::Timestamp, false), false),
            (1, Field::plain("host", DataType::Utf8, false), true),
        ] {
            let join = Rc::new(
                OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
                    kind: JoinKind::Semi,
                    pred: Predicate(ScalarExpr::Compare {
                        left: Box::new(ScalarExpr::Column(column)),
                        op: CompareOpKind::Eq,
                        right: Box::new(ScalarExpr::Column(2)),
                        semantics: ExprSemantics::Sql,
                    }),
                    left: scan.clone(),
                    right: free_variable_relation("t.X", &Schema::new(vec![relation])),
                }))
                .unwrap(),
            );
            let window = Operator::NonASAP(NonASAPOp::TimeRange {
                range: asap_types::ir::Slot::Value(Duration::from_secs(600)),
                kind: TimeRangeKind::Range,
                child: join.clone(),
            });
            let lowered = above_free_variable_joins(window, join.schema.clone());
            let on_top = matches!(lowered.operator, Operator::NonASAP(NonASAPOp::Join { .. }));
            assert_eq!(on_top, moves, "column {column}");
        }
    }

    /// C5. Over the series `[ts, value, host]`, a free variable join on a label
    /// (`host = Y.host`) moves above an instant window, and one on the
    /// sample value (`value > Y.t`) stays below it: the window keeps each
    /// series' latest row, so the two orders keep different rows
    /// (`free_variable_join_commutes_with_window`, which Pass 2 reads too).
    #[test]
    fn a_join_moves_above_an_instant_window_only_by_its_labels() {
        let schema = Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("host", DataType::Utf8, true),
            ],
            0,
            vec![],
        );
        let scan = Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
                source: Source::TimeSeries {
                    metric: "logins".into(),
                },
                predicates: vec![],
                schema: schema.clone(),
            }))
            .unwrap(),
        );
        for (column, op, relation, moves) in [
            (
                2,
                CompareOpKind::Eq,
                Field::plain("host", DataType::Utf8, false),
                true,
            ),
            (
                1,
                CompareOpKind::Gt,
                Field::plain("t", DataType::Float64, false),
                false,
            ),
        ] {
            let join = Rc::new(
                OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
                    kind: JoinKind::Semi,
                    pred: Predicate(ScalarExpr::Compare {
                        left: Box::new(ScalarExpr::Column(column)),
                        op,
                        right: Box::new(ScalarExpr::Column(3)),
                        semantics: ExprSemantics::Sql,
                    }),
                    left: scan.clone(),
                    right: free_variable_relation("t.X", &Schema::new(vec![relation])),
                }))
                .unwrap(),
            );
            let window = Operator::NonASAP(NonASAPOp::TimeRange {
                range: asap_types::ir::Slot::Value(Duration::from_secs(300)),
                kind: TimeRangeKind::Instant,
                child: join.clone(),
            });
            let lowered = above_free_variable_joins(window, join.schema.clone());
            let on_top = matches!(lowered.operator, Operator::NonASAP(NonASAPOp::Join { .. }));
            assert_eq!(on_top, moves, "column {column}");
        }
    }
}
