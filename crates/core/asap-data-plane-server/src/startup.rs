//! What a server starts from: the files its command line names and its
//! settings, read and checked together ([`check`]), then the data plane
//! built for its plan ([`ServerInputs::install`]): the plan file given, the
//! plan an earlier start saved ([`WorkloadToPlan::saved_plan`]), or one
//! made now ([`WorkloadToPlan::make_plan`]). `asapdb check` stops after the
//! first step; `asapdb serve` binds its ports before the second.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_executor::planner::workload::PlanningWorkload;
use asap_ingest_engine::{CollectorViewOptions, RawForwardOptions, RawMetrics};
use asap_ingest_otlp::LabelOptions;
use asap_query_clickhouse_http::ClickHouseHttpFallback;
use asap_query_prometheus_http::PrometheusHttpFallback;

use crate::collector_views_file;
use crate::engine::EngineOptions;
use crate::planning::{load_plan, read_json};
pub use crate::saved_plan::{ServerBuild, WorkloadToPlan};
use crate::settings::{DataSource, QueryFallback, Settings};
use crate::{DataPlane, IngestRoutes, DEFAULT_FORWARD_TIMEOUT};

/// The files a server's command line names, beside its settings, and its
/// raw store.
#[derive(Debug, Clone, Default)]
pub struct InputFiles {
    pub workload: Option<PathBuf>,
    pub plan: Option<PathBuf>,
    pub collector_views: Option<PathBuf>,
    /// Forward mode: every accepted Remote Write request is also delivered
    /// to this store, which answers what the plan does not.
    pub raw_store: Option<RawForwardOptions>,
}

/// A server's settings and files, read and checked ([`check`]).
pub struct ServerInputs {
    pub settings: Settings,
    pub workload: Option<WorkloadToPlan>,
    /// The text of the plan file given.
    pub plan: Option<String>,
    collector_views: Option<CollectorViewsFile>,
    otlp_label_options: LabelOptions,
    raw_store: Option<RawForwardOptions>,
}

/// Reads and checks `settings` and `files`: each file parses, is valid, and
/// fits the others. It does not plan, start the engine, contact another
/// server or open the data a server reads, so a server may still fail to
/// start.
pub fn check(settings: Settings, files: InputFiles) -> anyhow::Result<ServerInputs> {
    settings.validate()?;
    if files.raw_store.is_some() {
        anyhow::ensure!(
            matches!(
                settings.data_sources[..],
                [DataSource::PrometheusRemoteWrite {}]
            ),
            "--raw-store-url needs `prometheus_remote_write` to be the only data source: only \
             Remote Write requests are delivered to the raw store"
        );
    }
    let planning = settings.planning.deployment_inputs()?;
    let workload = match &files.workload {
        Some(path) => {
            let workload: PlanningWorkload = read_json(path)?;
            workload
                .validate()
                .with_context(|| format!("the workload {}", path.display()))?;
            Some(WorkloadToPlan {
                workload,
                planning,
                data_dir: settings.storage.data_dir().to_owned(),
            })
        }
        None => None,
    };
    let plan = match &files.plan {
        Some(path) => Some(checked_plan(path)?),
        None => None,
    };
    let collector_views = match &files.collector_views {
        Some(path) => {
            let views = collector_views_file::read(path)?;
            views
                .views_by_match_key()
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("the views of {}", path.display()))?;
            if let Some((_, plan_id)) = &plan {
                anyhow::ensure!(
                    views.plan_id == *plan_id,
                    "{} is of another plan: it names plan {}, and the plan is {plan_id}",
                    path.display(),
                    views.plan_id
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
        plan: plan.map(|(text, _)| text),
        collector_views,
        otlp_label_options,
        raw_store: files.raw_store,
    })
}

/// The text of the plan file at `path`, a valid plan the executor compiles,
/// and the plan's id.
fn checked_plan(path: &Path) -> anyhow::Result<(String, String)> {
    let plan = load_plan(path).with_context(|| format!("the plan {}", path.display()))?;
    let text = std::fs::read_to_string(path)?;
    Ok((text, plan.dag.plan_id().to_string()))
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
        let mut options = EngineOptions {
            persist_delay_ms: test_persist_delay_ms(),
            no_forward: settings.query_fallback.is_none() && self.raw_store.is_none(),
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
                    DataPlane::install(plan.to_owned(), options)
                };
                match settings.storage.views_dir() {
                    // The saved views file changes only after the plan is
                    // installed.
                    Some(dir) => collector_views_file::start_then_save(&dir, views, start)?,
                    None => start(Vec::new())?,
                }
            }
            None => DataPlane::install(plan.to_owned(), options)?,
        };
        let has = |source: &DataSource| settings.data_sources.contains(source);
        let mut state = state
            .with_ingest_routes(IngestRoutes {
                prometheus_remote_write: has(&DataSource::PrometheusRemoteWrite {}),
                victoriametrics_remote_write: has(&DataSource::VictoriaMetricsRemoteWrite {}),
                otlp: settings.otlp().is_some(),
            })
            .with_otlp_label_options(self.otlp_label_options.clone());
        let mut raw_store_timeout = DEFAULT_FORWARD_TIMEOUT;
        match &settings.query_fallback {
            Some(
                QueryFallback::Prometheus {
                    url,
                    timeout_seconds,
                }
                | QueryFallback::VictoriaMetrics {
                    url,
                    timeout_seconds,
                },
            ) => {
                raw_store_timeout = Duration::from_secs(*timeout_seconds);
                state = state
                    .with_prometheus_fallback(PrometheusHttpFallback::new(url, raw_store_timeout));
            }
            Some(QueryFallback::ClickHouse {
                url,
                timeout_seconds,
                database,
            }) => {
                let timeout = Duration::from_secs(*timeout_seconds);
                state = state.with_clickhouse_fallback(ClickHouseHttpFallback::new(
                    url, database, timeout,
                ))?;
            }
            None => {}
        }
        if let Some(options) = &self.raw_store {
            tracing::info!(raw_store = %options.url, "forward mode: raw samples and unplanned queries go to the raw store");
            state = state.with_raw_forward(options.clone(), raw_store_timeout)?;
        }
        Ok(state)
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
