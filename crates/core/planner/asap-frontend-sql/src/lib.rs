//! SQL front end: parse + plan (via DataFusion) → the name-based
//! [`UnresolvedOp`](asap_frontend_common::UnresolvedOp) tree, built directly
//! (issue ProjectASAP/ASAPPlanner#179) → [`resolve_root`].
//!
//! Emits the shared front-end tree (`UnresolvedOp` / `UnresolvedScalar`,
//! name-based [`ColumnRef`](asap_types::ir::scalar::ColumnRef)s) directly, rather
//! than a separate per-language relational tree; `resolve_root` binds it into
//! the unified [`OperatorNode`] IR, deriving every schema on the way.
//! Depends on DataFusion only — never on the PromQL parser.

mod error;
mod frequency;
mod sql;
#[cfg(feature = "test-support")]
pub mod test_support;

use std::rc::Rc;

use asap_frontend_common::resolve_root;
use asap_types::ir::{OperatorNode, QueryRoot};
use asap_types::workload::{AccuracyNote, PlanningWorkload, QueryLanguage, SqlDialect};

pub use error::SqlError;
pub use sql::SqlCatalog;
use sql::SqlLowerer;

/// Lower a single SQL query string to the resolved, canonical operator DAG,
/// parsed as `SqlDialect::DataFusionSQL`.
///
/// The `catalog` supplies table schemas (used both to plan the SQL with
/// DataFusion and to carry positional column identity into the resolved
/// DAG).
pub async fn lower_sql(query: &str, catalog: &SqlCatalog) -> Result<Rc<OperatorNode>, SqlError> {
    lower_sql_dialect(query, catalog, SqlDialect::DataFusionSQL).await
}

/// One SQL workload entry lowered ([`lower_sql_workload`]).
#[derive(Debug, Clone)]
pub struct LoweredSqlQuery {
    /// The entry's root.
    pub root: QueryRoot,
    /// What the lowering leaves outside the entry's accuracy target
    /// ([`AccuracyNote::TrailingWindowBoundaryRows`] when a trailing
    /// window's boundary rows are); `None` when it keeps every row SQL
    /// selects.
    pub accuracy_note: Option<AccuracyNote>,
}

/// Lower every entry of a SQL `workload` over the tables of `catalog`, batch
/// and repeating, in `QueryWorkload::entries()` order, under the workload's
/// dialect (`SqlDialect::DataFusionSQL` when the language is not SQL: the
/// legacy `DataFusion` alias), each with its own
/// `QueryRequirements::exact_bounds`, and each with its accuracy note. The
/// first entry that fails stops the lowering: its index and its error.
pub async fn lower_sql_workload(
    workload: &PlanningWorkload,
    catalog: &SqlCatalog,
) -> Result<Vec<LoweredSqlQuery>, (usize, SqlError)> {
    let dialect = match &workload.query_workload.language {
        QueryLanguage::SQL(dialect) => dialect.clone(),
        _ => SqlDialect::DataFusionSQL,
    };
    let mut lowered = Vec::new();
    for (entry_index, entry) in workload.query_workload.entries().enumerate() {
        let (root, boundary_rows_approximated) = lower_sql_with_bounds(
            &entry.query.0,
            catalog,
            dialect.clone(),
            entry.requirements.exact_bounds,
        )
        .await
        .map_err(|error| (entry_index, error))?;
        lowered.push(LoweredSqlQuery {
            root: QueryRoot::Operator(root),
            accuracy_note: boundary_rows_approximated
                .then_some(AccuracyNote::TrailingWindowBoundaryRows),
        });
    }
    Ok(lowered)
}

/// Lower a single SQL query string under an explicit [`SqlDialect`].
///
/// `ClickhouseSQL` parses via sqlparser's vendored `ClickHouseDialect`
/// (array-lambda syntax, `arr[-1]` indexing). It also teaches DataFusion's
/// planner the ClickHouse-only builtin functions listed in
/// `asap_sql_function_catalog::CLICKHOUSE_BUILTINS` (`uniqExact`, `countIf`)
/// — every other ClickHouse-only builtin still fails to plan.
/// `ElasticSQL` has no vendored parser and always returns `UnsupportedDialect`.
pub async fn lower_sql_dialect(
    query: &str,
    catalog: &SqlCatalog,
    dialect: SqlDialect,
) -> Result<Rc<OperatorNode>, SqlError> {
    Ok(lower_sql_with_bounds(query, catalog, dialect, false)
        .await?
        .0)
}

/// [`lower_sql_dialect`], keeping each trailing-window bound's openness
/// exactly when `exact_bounds` holds; with whether a trailing window's
/// boundary rows were approximated (read as `(T - w, T]`).
pub(crate) async fn lower_sql_with_bounds(
    query: &str,
    catalog: &SqlCatalog,
    dialect: SqlDialect,
    exact_bounds: bool,
) -> Result<(Rc<OperatorNode>, bool), SqlError> {
    let lowerer = SqlLowerer::with_dialect(catalog, dialect).with_exact_bounds(exact_bounds);
    let unresolved = lowerer.lower(query).await?;
    // Binding resolves names and derives every node's schema; result-type
    // checks (such as temporal subtraction, whose duration unit the IR cannot
    // represent) surface here as `ResolveDAGError::Schema`.
    let root = resolve_root(&unresolved)?;
    // ProjectASAP/ASAPPlanner#509 Example 2: the L2 and entropy idioms become frequency intents.
    let root = frequency::recognize_frequency_idioms(&root).unwrap_or(root);
    Ok((root, lowerer.boundary_rows_approximated()))
}
