//! [`PlanInstaller`]: installs a plan in one step, the ingest engine first,
//! then the query engine; queries see it only after both accepted it.

use std::sync::Arc;

use asap_executor::planner::plan::installable_plan::InstallablePlan;
use asap_ingest_engine::{EngineThreads, IngestEngine};
use asap_installed_plan::{InstallError, InstalledPlan, PlanId};
use asap_planner::{plan_parallelism, ParallelismInputs};
use asap_query_engine::{QueryEngine, QueryThreads};

/// Installs plans. v1 installs one: the plan file at startup.
pub(crate) struct PlanInstaller {
    ingest: Arc<IngestEngine>,
    query: Arc<QueryEngine>,
    /// The server's threads and switches, which each plan's parallelism
    /// plan is decided for.
    parallelism: ParallelismInputs,
}

impl PlanInstaller {
    pub(crate) fn new(
        ingest: Arc<IngestEngine>,
        query: Arc<QueryEngine>,
        parallelism: ParallelismInputs,
    ) -> Self {
        Self {
            ingest,
            query,
            parallelism,
        }
    }

    /// Validates `plan`, decides its parallelism plan
    /// ([`asap_planner::plan_parallelism`]) and checks that the query engine
    /// takes it, then
    /// installs it into the ingest engine and then the query engine,
    /// stopping at the first failure. The check comes first because the
    /// ingest engine's start writes to the view directory (the start
    /// marker, other plans' segments set aside): a plan the query engine
    /// refuses never gets that far. Queries reach a plan only through the
    /// query engine, which gets it last. Should the query engine still
    /// refuse it, the ingest engine, already ingesting for it, is stopped
    /// (its threads' owner is dropped), so neither runs a plan only one of
    /// them holds. v1 installs once: the engines refuse a second plan. A
    /// failed install at startup ends the data plane. Returns the owners of
    /// the ingest engine's threads and of the query workers.
    pub(crate) fn install(
        &self,
        plan: InstallablePlan,
    ) -> Result<(EngineThreads, QueryThreads), InstallError> {
        plan.validate()
            .map_err(|error| InstallError::new(format!("{:#}", anyhow::Error::from(error))))?;
        let parallelism = plan_parallelism(&plan, &self.parallelism)
            .map_err(|error| InstallError::new(error.to_string()))?;
        // v1 installs one plan, as plan 1.
        let plan = InstalledPlan {
            id: PlanId(1),
            plan,
            parallelism,
        };
        self.query.check(&plan)?;
        let engine_threads = self.ingest.install(&plan)?;
        let query_threads = self.query.install(&plan)?;
        Ok((engine_threads, query_threads))
    }
}

#[cfg(test)]
mod tests {
    use asap_query_engine::NotAnswered;
    use asap_storage_engine::StorageConfig;

    use super::*;
    use crate::planning::test_support::one_query_plan;
    use crate::test_support;

    const QUERY: &str = "sum_over_time(data[10s])";

    /// The two engines, over one store.
    fn parts() -> (Arc<IngestEngine>, Arc<QueryEngine>) {
        let options = test_support::options();
        let (raw_writer, view_writer, snapshots) =
            asap_storage_engine::open(StorageConfig::default());
        let ingest = Arc::new(IngestEngine::new(options.ingest(), raw_writer, view_writer));
        let query = Arc::new(QueryEngine::new(options.query(), snapshots));
        (ingest, query)
    }

    /// The plan the query engine holds, if any.
    fn plan_of(query: &QueryEngine) -> Option<PlanId> {
        query.installed().map(|installed| installed.plan())
    }

    /// Whether the query engine matches `query` to a plan (an unmatched
    /// query is the only one answered `Unmatched`).
    async fn matched(query: &QueryEngine, text: &str) -> bool {
        !matches!(query.instant(text, 0).await, Err(NotAnswered::Unmatched))
    }

    /// A plan installs into both engines as plan 1, and queries match it; a
    /// second plan is refused and the first stays.
    #[tokio::test]
    async fn installs_one_plan_into_both_engines() {
        let (ingest, query) = parts();
        let installer =
            PlanInstaller::new(ingest.clone(), query.clone(), ParallelismInputs::default());
        let _threads = installer.install(one_query_plan(QUERY, false)).unwrap();
        let other = one_query_plan("count_over_time(data[10s])", false);
        assert!(installer.install(other).is_err());
        assert!(ingest.installed().is_some());
        assert_eq!(plan_of(&query), Some(PlanId(1)));
        assert!(matched(&query, QUERY).await);
        assert!(!matched(&query, "count_over_time(data[10s])").await);
    }

    /// An invalid plan reaches neither engine. A plan the query engine
    /// refuses (here: it already holds one) is refused before the ingest
    /// engine gets it. A plan the ingest engine refuses never reaches the
    /// query engine.
    #[tokio::test]
    async fn a_failed_install_leaves_no_plan_answering() {
        let held = || {
            let plan = one_query_plan("count_over_time(data[10s])", false);
            InstalledPlan {
                id: PlanId(7),
                parallelism: plan_parallelism(&plan, &ParallelismInputs::default()).unwrap(),
                plan,
            }
        };
        let mut invalid = one_query_plan(QUERY, false);
        invalid.query_texts.push("up".into());
        // An invalid plan: neither engine gets it.
        let (ingest, query) = parts();
        let installer =
            PlanInstaller::new(ingest.clone(), query.clone(), ParallelismInputs::default());
        assert!(installer.install(invalid).is_err());
        assert!(ingest.installed().is_none());
        assert_eq!(plan_of(&query), None);
        // The query engine refuses: checked first, so the ingest engine
        // does not get it.
        let (ingest, query) = parts();
        let _held = query.install(&held()).unwrap();
        let installer =
            PlanInstaller::new(ingest.clone(), query.clone(), ParallelismInputs::default());
        assert!(installer.install(one_query_plan(QUERY, false)).is_err());
        assert!(ingest.installed().is_none());
        assert!(!matched(&query, QUERY).await);
        // The ingest engine refuses: the query engine does not get it.
        let (ingest, query) = parts();
        let _held = ingest.install(&held()).unwrap();
        let installer =
            PlanInstaller::new(ingest.clone(), query.clone(), ParallelismInputs::default());
        assert!(installer.install(one_query_plan(QUERY, false)).is_err());
        assert_eq!(plan_of(&query), None);
        assert!(!matched(&query, QUERY).await);
    }
}
