//! Lowering steps only tests call, exposed under the `test-support` feature.
use asap_frontend_common::UnresolvedOp;

use crate::sql::{SqlCatalog, SqlLowerer};
use crate::SqlError;

/// `query` lowered to the name-based tree, parsed as
/// `SqlDialect::DataFusionSQL`, before `resolve_root` binds it and before
/// frequency recognition.
pub async fn lower_unresolved(query: &str, catalog: &SqlCatalog) -> Result<UnresolvedOp, SqlError> {
    SqlLowerer::new(catalog).lower(query).await
}

/// `query` lowered as `lower_sql_dialect` lowers it under
/// `SqlDialect::DataFusionSQL`, keeping each trailing-window bound's
/// openness when `exact_bounds` holds, with whether a trailing window's
/// boundary rows were approximated (read as `(T - w, T]`).
pub async fn lower_with_bounds(
    query: &str,
    catalog: &SqlCatalog,
    exact_bounds: bool,
) -> Result<(std::rc::Rc<asap_types::ir::OperatorNode>, bool), SqlError> {
    crate::lower_sql_with_bounds(
        query,
        catalog,
        asap_types::workload::SqlDialect::DataFusionSQL,
        exact_bounds,
    )
    .await
}
