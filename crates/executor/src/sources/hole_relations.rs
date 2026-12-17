//! The rows bound to a plan's holes for one run, over the store that holds
//! its raw data and materialized views.

use super::*;
use planner_types::ir::HoleId;
use std::collections::BTreeMap;

/// `store` with the rows of each bound hole: what a runtime hands one query
/// run of a round. Raw data and materialized views are read from `store`;
/// a `HoleRelation` reads the rows bound to its hole.
///
/// Example: q2 reads `host IN $Y`; after q1 returns hosts `a` and `b`, the
/// round runs q2 over `BoundHoleRelations::new(store).bind(HoleId::new("triage.Y"),
/// vec![rows_a_b])`.
pub struct BoundHoleRelations {
    store: Arc<dyn DataStore>,
    relations: BTreeMap<HoleId, Vec<Batch>>,
}

impl BoundHoleRelations {
    /// `store` with no hole bound.
    pub fn new(store: Arc<dyn DataStore>) -> Self {
        Self {
            store,
            relations: BTreeMap::new(),
        }
    }

    /// These bindings with `hole` bound to `batches` (replacing an earlier
    /// binding of it). An empty `batches` binds no row.
    pub fn bind(mut self, hole: HoleId, batches: Vec<Batch>) -> Self {
        self.relations.insert(hole, batches);
        self
    }
}

impl DataStore for BoundHoleRelations {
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

    fn read_hole_relation(
        &self,
        hole: &HoleId,
        schema: &SchemaRef,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let batches = self
            .relations
            .get(hole)
            .ok_or_else(|| Error::Invalid(format!("hole {} is not bound", hole.0)))?;
        if let Some(batch) = batches.iter().find(|batch| batch.schema() != schema) {
            return Err(Error::Invalid(format!(
                "hole {} is bound to rows of {:?}, not of its relation's {:?}",
                hole.0,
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
