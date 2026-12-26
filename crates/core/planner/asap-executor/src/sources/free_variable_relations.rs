//! The rows bound to a plan's free variables for one run, over the store that holds
//! its raw data and materialized views.

use super::*;
use planner_types::ir::FreeVariableId;
use std::collections::BTreeMap;

/// `store` with the rows of each bound free variable: what a runtime hands one query
/// run of a round. Raw data and materialized views are read from `store`;
/// a `FreeVariableRelation` reads the rows bound to its free variable.
///
/// Example: q2 reads `host IN $Y`; after q1 returns hosts `a` and `b`, the
/// round runs q2 over `BoundFreeVariableRelations::new(store).bind(FreeVariableId::new("triage.Y"),
/// vec![rows_a_b])`.
pub struct BoundFreeVariableRelations {
    store: Arc<dyn DataStore>,
    relations: BTreeMap<FreeVariableId, Vec<Batch>>,
}

impl BoundFreeVariableRelations {
    /// `store` with no free variable bound.
    pub fn new(store: Arc<dyn DataStore>) -> Self {
        Self {
            store,
            relations: BTreeMap::new(),
        }
    }

    /// These bindings with `free_variable` bound to `batches` (replacing an earlier
    /// binding of it). An empty `batches` binds no row.
    pub fn bind(mut self, free_variable: FreeVariableId, batches: Vec<Batch>) -> Self {
        self.relations.insert(free_variable, batches);
        self
    }
}

impl DataStore for BoundFreeVariableRelations {
    fn read_raw_data(
        &self,
        source: &Source,
        request: &RawDataRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        self.store.read_raw_data(source, request, context)
    }

    fn read_materialized_view(
        &self,
        view: &MaterializedView,
        request: &MaterializedViewRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        self.store.read_materialized_view(view, request, context)
    }

    fn read_free_variable_relation(
        &self,
        free_variable: &FreeVariableId,
        schema: &SchemaRef,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let batches = self.relations.get(free_variable).ok_or_else(|| {
            Error::Invalid(format!("free variable {} is not bound", free_variable.0))
        })?;
        if let Some(batch) = batches.iter().find(|batch| batch.schema() != schema) {
            return Err(Error::Invalid(format!(
                "free variable {} is bound to rows of {:?}, not of its relation's {:?}",
                free_variable.0,
                batch.schema().fields,
                schema.fields
            )));
        }
        Ok(memory::stream_batches(
            batches.iter().cloned().map(Ok),
            context,
        ))
    }
}
