//! What a server starts from: the files its command line names and its
//! settings, read and checked together ([`check`]), then the data plane
//! built for its plan ([`ServerInputs::install`]): the plan file given, or the
//! plan that an earlier start saved or that is made now
//! ([`WorkloadToPlan::saved_or_new_plan`]). `asapdb check` stops after the
//! first step; `asapdb serve` binds its ports before the second.

use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_executor::planner::workload::{PlanningWorkload, QueryLanguage, SqlDialect};
use asap_ingest_engine::{CollectorViewOptions, RawMetrics};
use asap_ingest_otlp::LabelOptions;
use asap_planner::InstallablePlan;

use crate::collector_views_file;
pub use crate::data_directory::DataDirectory;
use crate::planning::{parse_plan, read_json};
pub use crate::saved_plan::{ServerBuild, WorkloadToPlan};
use crate::settings::{DataSource, Settings};
use crate::{DataPlane, IngestRoutes};

/// The file that gives a server its plan.
#[derive(Debug, Clone, Copy)]
pub enum PlanSourceFile<'a> {
    /// A workload file, which the server plans.
    Workload(&'a Path),
    /// A plan file, used as it is.
    Plan(&'a Path),
}

/// What gives a server its plan, read and checked.
pub enum PlanSource {
    Workload(Box<WorkloadToPlan>),
    /// A plan file's text.
    Plan(String),
}

/// A server's settings and files, read and checked ([`check`]).
pub struct ServerInputs {
    pub settings: Settings,
    /// `None` when only a configuration was checked.
    pub plan_source: Option<PlanSource>,
    /// With the path it was read from.
    collector_views: Option<(PathBuf, CollectorViewsFile)>,
    otlp_label_options: LabelOptions,
}

/// Reads and checks `settings` and the files a server's command line names:
/// each file parses, is valid, and fits the others. It does not plan, start
/// the engine, contact another server or open the data a server reads, so a
/// server may still fail to start.
pub fn check(
    settings: Settings,
    plan_source: Option<PlanSourceFile<'_>>,
    collector_views: Option<&Path>,
) -> anyhow::Result<ServerInputs> {
    settings.validate()?;
    let planning = settings.deployment_inputs()?;
    let mut plan_id = None;
    let plan_source = match plan_source {
        Some(PlanSourceFile::Workload(path)) => {
            let workload: PlanningWorkload = read_json(path)?;
            workload
                .validate()
                .with_context(|| format!("the workload {}", path.display()))?;
            if let Some(database) = &settings.existing_database {
                database.ensure_answers(&workload.query_workload.language, "the workload")?;
            }
            Some(PlanSource::Workload(Box::new(WorkloadToPlan {
                workload,
                planning,
            })))
        }
        Some(PlanSourceFile::Plan(path)) => {
            // Read once: the file may be a pipe.
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?;
            let plan = parse_plan(&text).with_context(|| format!("the plan {}", path.display()))?;
            if let Some(database) = &settings.existing_database {
                database.ensure_answers(&language(&plan), "the plan")?;
            }
            plan_id = Some(plan.dag.plan_id().to_string());
            Some(PlanSource::Plan(text))
        }
        None => None,
    };
    let collector_views = match collector_views {
        Some(path) => {
            let views: CollectorViewsFile = read_json(path)?;
            views
                .views_by_match_key()
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("the views of {}", path.display()))?;
            if let Some(plan_id) = plan_id {
                ensure_views_of_plan(path, &views, &plan_id)?;
            }
            Some((path.to_owned(), views))
        }
        None => None,
    };
    let otlp = settings.otlp();
    let mut otlp_label_options =
        LabelOptions::from_setting(otlp.map_or(&[], |otlp| &otlp.promote_resource_attributes));
    if let Some((_, views)) = &collector_views {
        anyhow::ensure!(
            otlp.is_some(),
            "--collector-views needs an `otlp` data source: a collector sends its views over OTLP"
        );
        otlp_label_options = collector_views_file::otlp_label_options(otlp_label_options, views)
            .map_err(anyhow::Error::msg)?;
    }
    Ok(ServerInputs {
        settings,
        plan_source,
        collector_views,
        otlp_label_options,
    })
}

/// Checks that `views`, read from `path`, are of the plan `plan_id`.
fn ensure_views_of_plan(
    path: &Path,
    views: &CollectorViewsFile,
    plan_id: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        views.plan_id == plan_id,
        "{} is of another plan: it names plan {}, and the plan is {plan_id}",
        path.display(),
        views.plan_id,
    );
    Ok(())
}

/// The language of `plan`'s queries.
fn language(plan: &InstallablePlan) -> QueryLanguage {
    let is_sql = |query: &String| asap_query_engine::is_sql(query);
    match plan.query_texts.iter().any(is_sql) {
        true => QueryLanguage::SQL(SqlDialect::ClickhouseSQL),
        false => QueryLanguage::PromQL,
    }
}

impl ServerInputs {
    /// Takes the data directory, for this process alone, when the server
    /// writes to it: the plan it makes, or its views. `Err` when either
    /// cannot be written.
    pub fn open_data_directory(&self) -> anyhow::Result<Option<DataDirectory>> {
        let storage = &self.settings.storage;
        let makes_plan = matches!(self.plan_source, Some(PlanSource::Workload(_)));
        if !makes_plan && !storage.persist_views {
            return Ok(None);
        }
        let directory = DataDirectory::open(storage.data_dir())?;
        if storage.persist_views {
            directory.ensure_views_can_be_written()?;
        }
        Ok(Some(directory))
    }

    /// Builds the storage, both engines and the adapters' state with
    /// `plan` (a plan file's text) installed. The views are written to
    /// `data_directory` ([`Self::open_data_directory`]); `Err` without one
    /// when the settings persist them.
    pub fn install(
        &self,
        plan: &str,
        data_directory: Option<&DataDirectory>,
    ) -> anyhow::Result<DataPlane> {
        #[cfg(feature = "test-support")]
        crate::test_delays::sleep("ASAP_TEST_INSTALL_DELAY_MS");
        let settings = &self.settings;
        let existing_database = settings.existing_database.as_ref();
        let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
        let mut options = settings.engine_options(u32::try_from(cores).unwrap_or(u32::MAX));
        if settings.storage.persist_views {
            let directory = data_directory.context("storing the views needs a data directory")?;
            options.view_dir = Some(directory.views_dir());
        }
        // The view directory tells a restart only when views are persisted.
        options.ingestion.restarted = data_directory.is_some_and(DataDirectory::held_plan_inputs);
        #[cfg(feature = "test-support")]
        {
            options.persist_delay_ms = crate::test_delays::delay_ms("ASAP_TEST_PERSIST_DELAY_MS");
        }
        let state = match &self.collector_views {
            Some((path, views)) => {
                // A plan made from a workload is known only now.
                let plan_id = parse_plan(plan)?.dag.plan_id().to_string();
                ensure_views_of_plan(path, views, &plan_id)?;
                options.ingestion.raw_metrics = RawMetrics::of_views_file(views);
                let view_dir = options.view_dir.clone();
                let start = |previous_plan_match_keys| {
                    options.collector = CollectorViewOptions {
                        previous_plan_match_keys,
                        ..CollectorViewOptions::from(views)
                    };
                    DataPlane::install(plan.to_owned(), options, existing_database)
                };
                match view_dir {
                    // The saved views file changes only after the plan is
                    // installed.
                    Some(dir) => collector_views_file::start_then_save(&dir, views, start)?,
                    None => start(Vec::new())?,
                }
            }
            None => DataPlane::install(plan.to_owned(), options, existing_database)?,
        };
        let has = |source: &DataSource| settings.data_sources.contains(source);
        Ok(state
            .with_ingest_routes(IngestRoutes {
                prometheus_remote_write: has(&DataSource::PrometheusRemoteWrite {}),
                victoriametrics_remote_write: has(&DataSource::VictoriaMetricsRemoteWrite {}),
                otlp: settings.otlp().is_some(),
            })
            .with_otlp_label_options(self.otlp_label_options.clone()))
    }
}
