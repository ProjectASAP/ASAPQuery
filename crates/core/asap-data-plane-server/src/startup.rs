//! What a server starts from: the files its command line names and its
//! settings, read and checked together ([`check`]), then the data plane
//! built for its plan ([`ServerInputs::install`]): the plan file given, the
//! plan an earlier start saved ([`WorkloadToPlan::saved_plan`]), or one
//! made now ([`WorkloadToPlan::make_plan`]). `asapdb check` stops after the
//! first step; `asapdb serve` binds its ports before the second.

use std::path::{Path, PathBuf};
#[cfg(feature = "test-support")]
use std::time::Duration;

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_executor::planner::workload::{PlanningWorkload, QueryLanguage, SqlDialect};
use asap_ingest_engine::{CollectorViewOptions, RawMetrics};
use asap_ingest_otlp::LabelOptions;

use crate::collector_views_file;
use crate::engine::EngineOptions;
use crate::planning::{load_plan, read_json};
pub use crate::saved_plan::{ServerBuild, WorkloadToPlan};
use crate::settings::{DataSource, Settings};
use crate::{DataPlane, IngestRoutes};

/// The files a server's command line names, beside its settings.
#[derive(Debug, Clone, Default)]
pub struct InputFiles {
    pub workload: Option<PathBuf>,
    pub plan: Option<PathBuf>,
    pub collector_views: Option<PathBuf>,
}

/// A server's settings and files, read and checked ([`check`]).
pub struct ServerInputs {
    pub settings: Settings,
    pub workload: Option<WorkloadToPlan>,
    /// The text of the plan file given.
    pub plan: Option<String>,
    collector_views: Option<CollectorViewsFile>,
    otlp_label_options: LabelOptions,
}

/// Reads and checks `settings` and `files`: each file parses, is valid, and
/// fits the others. It does not plan, start the engine, contact another
/// server or open the data a server reads, so a server may still fail to
/// start.
pub fn check(settings: Settings, files: InputFiles) -> anyhow::Result<ServerInputs> {
    settings.validate()?;
    let planning = settings.planning.deployment_inputs()?;
    let workload = match &files.workload {
        Some(path) => {
            let workload: PlanningWorkload = read_json(path)?;
            workload
                .validate()
                .with_context(|| format!("the workload {}", path.display()))?;
            if let Some(database) = &settings.existing_database {
                database.ensure_answers(&workload.query_workload.language, "the workload")?;
            }
            Some(WorkloadToPlan {
                workload,
                planning,
                data_dir: settings.storage.data_dir().to_owned(),
            })
        }
        None => None,
    };
    let plan = match &files.plan {
        Some(path) => {
            let plan = checked_plan(path)?;
            if let Some(database) = &settings.existing_database {
                database.ensure_answers(&plan.language, "the plan")?;
            }
            Some(plan)
        }
        None => None,
    };
    let collector_views = match &files.collector_views {
        Some(path) => {
            let views = collector_views_file::read(path)?;
            views
                .views_by_match_key()
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("the views of {}", path.display()))?;
            if let Some(plan) = &plan {
                anyhow::ensure!(
                    views.plan_id == plan.id,
                    "{} is of another plan: it names plan {}, and the plan is {}",
                    path.display(),
                    views.plan_id,
                    plan.id
                );
            }
            Some(views)
        }
        None => None,
    };
    let otlp = settings.otlp();
    let mut otlp_label_options =
        LabelOptions::from_setting(otlp.map_or(&[], |otlp| &otlp.promote_resource_attributes));
    if let Some(views) = &collector_views {
        anyhow::ensure!(
            otlp.is_some(),
            "--collector-views needs an `otlp` data source: a collector sends its views over OTLP"
        );
        otlp_label_options = collector_views_file::otlp_label_options(otlp_label_options, views)
            .map_err(anyhow::Error::msg)?;
    }
    Ok(ServerInputs {
        settings,
        workload,
        plan: plan.map(|plan| plan.text),
        collector_views,
        otlp_label_options,
    })
}

/// A plan file's text, the plan's id and its queries' language.
struct PlanFile {
    text: String,
    id: String,
    language: QueryLanguage,
}

/// The plan file at `path`, a valid plan the executor compiles.
fn checked_plan(path: &Path) -> anyhow::Result<PlanFile> {
    let plan = load_plan(path).with_context(|| format!("the plan {}", path.display()))?;
    let is_sql = |query: &String| asap_query_engine::is_sql(query);
    Ok(PlanFile {
        text: std::fs::read_to_string(path)?,
        id: plan.dag.plan_id().to_string(),
        language: match plan.query_texts.iter().any(is_sql) {
            true => QueryLanguage::SQL(SqlDialect::ClickhouseSQL),
            false => QueryLanguage::PromQL,
        },
    })
}

impl ServerInputs {
    /// Builds the storage, both engines and the adapters' state with
    /// `plan` (a plan file's text) installed.
    pub fn install(&self, plan: &str) -> anyhow::Result<DataPlane> {
        #[cfg(feature = "test-support")]
        std::thread::sleep(Duration::from_millis(test_delay_ms(
            "ASAP_TEST_INSTALL_DELAY_MS",
        )));
        let settings = &self.settings;
        let existing_database = settings.existing_database.as_ref();
        let mut options = EngineOptions {
            persist_delay_ms: test_persist_delay_ms(),
            ..settings.engine_options()
        };
        let state = match &self.collector_views {
            Some(views) => {
                options.ingestion.raw_metrics = RawMetrics::of_views_file(views);
                let start = |previous_plan_match_keys| {
                    options.collector = CollectorViewOptions {
                        previous_plan_match_keys,
                        ..CollectorViewOptions::from(views)
                    };
                    DataPlane::install(plan.to_owned(), options, existing_database)
                };
                match settings.storage.views_dir() {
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

/// For tests: how long each persist thread waits before writing each
/// window, as a slow disk would (`ASAP_TEST_PERSIST_DELAY_MS`).
#[cfg(feature = "test-support")]
fn test_persist_delay_ms() -> u64 {
    test_delay_ms("ASAP_TEST_PERSIST_DELAY_MS")
}

/// The milliseconds the environment variable `name` holds, 0 without it.
#[cfg(feature = "test-support")]
pub(crate) fn test_delay_ms(name: &str) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(0)
}

#[cfg(not(feature = "test-support"))]
fn test_persist_delay_ms() -> u64 {
    0
}
