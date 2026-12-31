//! The deployment settings ([`Settings`]): the configuration file
//! `asapdb.yaml`, which every key below names. This is the one definition of
//! each setting: the file, `--set` and the tables of
//! `docs/cli-reference/configuration.md` are all read from it.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use anyhow::Context;
use asap_executor::planner::workload::QueryLanguage;
use asap_ingest_engine::{IngestionOptions, RawForwardOptions};
use asap_planner::ParallelismInputs;
use serde::{Deserialize, Serialize};
use serde_yaml::{Mapping, Value};

use crate::engine::{EngineOptions, PrecomputeMode, ServerThreads};
use crate::planning::{read_json, DeploymentInputs};

#[cfg(test)]
mod reference;

/// The deployment settings: a configuration file's top level. A key left out
/// takes its default; an unknown key is an error.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// On SIGTERM or SIGINT, how long the shutdown may take in all: the
    /// refreshed windows still queued are written and synced, then the
    /// servers finish the requests in flight. Past it the server exits
    /// anyway, with status 1 if windows were left unwritten.
    pub shutdown_timeout_seconds: u64,
    pub log: LogSettings,
    pub planning: PlanningSettings,
    pub listen: ListenSettings,
    /// Where data comes from, one entry per source, each with its `type`.
    /// The server accepts data from these sources only.
    pub data_sources: Vec<DataSource>,
    pub existing_database: Option<ExistingDatabase>,
    pub ingest: IngestSettings,
    pub storage: StorageSettings,
    pub query: QuerySettings,
    pub precompute: PrecomputeSettings,
    pub threads: ThreadSettings,
    pub limits: LimitSettings,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            shutdown_timeout_seconds: 20,
            log: LogSettings::default(),
            planning: PlanningSettings::default(),
            listen: ListenSettings::default(),
            data_sources: vec![DataSource::PrometheusRemoteWrite {}],
            existing_database: None,
            ingest: IngestSettings::default(),
            storage: StorageSettings::default(),
            query: QuerySettings::default(),
            precompute: PrecomputeSettings::default(),
            threads: ThreadSettings::default(),
            limits: LimitSettings::default(),
        }
    }
}

/// The server's log.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LogSettings {
    /// The least severe messages logged: `error`, `warn`, `info`, `debug` or
    /// `trace`. The `RUST_LOG` environment variable overrides it.
    pub level: LogLevel,
}

/// `log.level`'s values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    /// The level's name, as `RUST_LOG` reads it.
    pub fn as_str(self) -> &'static str {
        match self {
            LogLevel::Error => "error",
            LogLevel::Warn => "warn",
            LogLevel::Info => "info",
            LogLevel::Debug => "debug",
            LogLevel::Trace => "trace",
        }
    }
}

/// What the planner plans for, for `asapdb plan` and for a server given a
/// workload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct PlanningSettings {
    /// The tables a SQL workload reads (a JSON file): a list of `{"name",
    /// "time_column", "label_columns"}`, each a stored metric's samples.
    pub sql_tables: Option<PathBuf>,
    /// The deployment capabilities (a JSON file). A field the file leaves
    /// out keeps what this server executes and keeps, as does no file.
    pub deployment_capabilities: Option<PathBuf>,
    /// The cost inputs (a JSON file): the cost model, the resource speed and
    /// the measured operation costs. A field left out takes the planner's
    /// default.
    pub cost_inputs: Option<PathBuf>,
    /// Accept every query output regardless of its accuracy guarantee:
    /// plans are compared on cost alone.
    pub ignore_accuracy_guarantees: bool,
}

/// The addresses the server listens on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ListenSettings {
    /// Address of every HTTP route: ingestion, the query APIs, status and
    /// `/metrics`. `--listen` sets it.
    pub http: String,
}

impl Default for ListenSettings {
    fn default() -> Self {
        Self {
            http: "0.0.0.0:8088".into(),
        }
    }
}

/// One entry of `data_sources`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DataSource {
    /// Prometheus Remote Write, on `POST /api/v1/write`.
    PrometheusRemoteWrite {},
    /// VictoriaMetrics' Remote Write, on `POST /api/v1/import`.
    #[serde(rename = "victoriametrics_remote_write")]
    VictoriaMetricsRemoteWrite {},
    /// OTLP metrics, on `POST /v1/metrics` and optionally over gRPC.
    Otlp(OtlpSource),
    /// A CSV or JSON-lines file, read once at startup after the plan is
    /// ready. The server answers queries meanwhile; a row that does not
    /// parse stops it.
    File(FileSource),
}

impl DataSource {
    /// Its `type`.
    fn type_name(&self) -> &'static str {
        match self {
            Self::PrometheusRemoteWrite {} => "prometheus_remote_write",
            Self::VictoriaMetricsRemoteWrite {} => "victoriametrics_remote_write",
            Self::Otlp(_) => "otlp",
            Self::File(_) => "file",
        }
    }
}

/// The `otlp` data source.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct OtlpSource {
    /// Also accept OTLP over gRPC on this address (`0.0.0.0:4317` by
    /// convention).
    pub grpc_listen: Option<String>,
    /// OTLP resource attributes, by their OTLP names, that are labels of
    /// every series of their resource, as Prometheus'
    /// `otlp.promote_resource_attributes`. With `--collector-views`, that
    /// file's list is used, and this one, if given, must name the same
    /// attributes. Without either, a resource gives only `job` (from
    /// `service.namespace` and `service.name`) and `instance` (from
    /// `service.instance.id`).
    pub promote_resource_attributes: Vec<String>,
}

/// The rows of a `file` source handed to the engine at once.
const FILE_BATCH_ROWS: usize = 1000;

/// The `file` data source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FileSource {
    /// The file.
    pub path: PathBuf,
    /// `csv` (a header row naming the columns) or `json` (one JSON object
    /// per line).
    #[serde(default)]
    pub format: FileFormat,
    /// Every sample's metric name.
    pub metric: String,
    /// The column holding each row's value.
    pub value_column: String,
    /// The columns that are labels.
    #[serde(default)]
    pub label_columns: Vec<String>,
    /// The column holding each row's timestamp: integer milliseconds (CSV),
    /// or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in `timestamp_unit`
    /// (JSON, which requires it). A CSV row without one is at
    /// `start_ts_ms + row * ts_step_ms`.
    #[serde(default)]
    pub timestamp_column: Option<String>,
    /// JSON only: `seconds` (the default) or `millis`.
    #[serde(default)]
    pub timestamp_unit: Option<TimestampUnit>,
    /// CSV without a timestamp column: the first row's timestamp (ms), by
    /// default 0.
    #[serde(default)]
    pub start_ts_ms: Option<i64>,
    /// CSV without a timestamp column: milliseconds between rows.
    #[serde(default)]
    pub ts_step_ms: Option<i64>,
    /// Once the file is read, raise the event-time barrier to its newest
    /// sample, so every window ending by then is refreshed at once. Only
    /// when the file is the only source: the barrier makes any other sample
    /// at or before it late.
    #[serde(default)]
    pub advance_watermark: bool,
}

/// The `file` data source's `format`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    #[default]
    Csv,
    Json,
}

/// The `file` data source's `timestamp_unit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum TimestampUnit {
    Seconds,
    Millis,
}

impl FileSource {
    /// The file as the file adapter reads it; `Err` for keys that do not fit
    /// together.
    pub fn source(&self) -> anyhow::Result<asap_ingest_file::FileSource> {
        use asap_ingest_file::{CsvTimestamps, FileFormat as Format, TimestampUnit as Unit};
        for (key, is_set) in [
            ("start_ts_ms", self.start_ts_ms.is_some()),
            ("ts_step_ms", self.ts_step_ms.is_some()),
        ] {
            anyhow::ensure!(
                !is_set || self.timestamp_column.is_none(),
                "`{key}` is for a CSV file without a `timestamp_column`"
            );
        }
        let format = match (self.format, self.timestamp_column.clone()) {
            (FileFormat::Csv, _) if self.timestamp_unit.is_some() => anyhow::bail!(
                "`timestamp_unit` is for `format: json`: a CSV timestamp column holds milliseconds"
            ),
            (FileFormat::Csv, Some(column)) => Format::Csv {
                timestamps: CsvTimestamps::Column(column),
            },
            (FileFormat::Csv, None) => Format::Csv {
                timestamps: CsvTimestamps::Synthesized {
                    start_ms: self.start_ts_ms.unwrap_or(0),
                    step_ms: self
                        .ts_step_ms
                        .context("`ts_step_ms` is required without `timestamp_column`")?,
                },
            },
            (FileFormat::Json, Some(timestamp_col)) => Format::JsonLines {
                timestamp_col,
                timestamp_unit: match self.timestamp_unit {
                    None | Some(TimestampUnit::Seconds) => Unit::Seconds,
                    Some(TimestampUnit::Millis) => Unit::Millis,
                },
            },
            (FileFormat::Json, None) => {
                anyhow::bail!("`format: json` requires `timestamp_column`")
            }
        };
        Ok(asap_ingest_file::FileSource {
            path: self.path.clone(),
            format,
            metric_name: self.metric.clone(),
            value_col: self.value_column.clone(),
            label_cols: self.label_columns.clone(),
            batch_size: FILE_BATCH_ROWS,
        })
    }
}

/// The database AsapDB sits in front of. It answers the queries the plan
/// does not answer and, unless it is ClickHouse, every other request AsapDB
/// does not serve, such as `/api/v1/labels`. Without one, they are refused.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ExistingDatabase {
    /// `prometheus` or `victoriametrics` for PromQL queries, `clickhouse`
    /// for SQL queries.
    #[serde(rename = "type")]
    pub database_type: DatabaseType,
    /// Its base URL; for ClickHouse, that of its HTTP interface.
    pub url: String,
    /// Required. The database your data sources send samples to: `asapdb`,
    /// which writes them to the existing database, or `existing_database`,
    /// which sends AsapDB a copy. `asapdb` needs type `victoriametrics`,
    /// and `prometheus_remote_write` as the only data source.
    #[serde(default)]
    pub ingest_through: Option<IngestThrough>,
    /// Seconds a request sent to it may take before it fails with 502.
    #[serde(default = "default_existing_database_timeout_seconds")]
    pub timeout_seconds: u64,
    /// `clickhouse` only: the database the queries run in, by default
    /// `default`.
    #[serde(default)]
    pub database: Option<String>,
    /// `ingest_through: asapdb` only: bytes of write requests waiting to be
    /// written to it beyond which AsapDB answers writes with 503, by default
    /// 268435456.
    #[serde(default)]
    pub write_queue_max_bytes: Option<u64>,
    /// `ingest_through: asapdb` only: write requests sent to it at once, by
    /// default 4.
    #[serde(default)]
    pub write_concurrency: Option<usize>,
}

/// `existing_database.type`'s values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum DatabaseType {
    Prometheus,
    VictoriaMetrics,
    ClickHouse,
}

/// `existing_database.ingest_through`'s values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum IngestThrough {
    #[serde(rename = "asapdb")]
    AsapDB,
    ExistingDatabase,
}

fn default_existing_database_timeout_seconds() -> u64 {
    // Prometheus's default `--query.timeout`.
    120
}

impl ExistingDatabase {
    /// A database that already gets the samples, with every other setting at
    /// its default.
    pub fn new(database_type: DatabaseType, url: impl Into<String>) -> Self {
        Self {
            database_type,
            url: url.into(),
            ingest_through: Some(IngestThrough::ExistingDatabase),
            timeout_seconds: default_existing_database_timeout_seconds(),
            database: None,
            write_queue_max_bytes: None,
            write_concurrency: None,
        }
    }

    pub(crate) fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_seconds)
    }

    /// How accepted writes reach it; `None` when AsapDB writes nothing to
    /// it.
    pub(crate) fn writes(&self) -> Option<RawForwardOptions> {
        if self.ingest_through != Some(IngestThrough::AsapDB) {
            return None;
        }
        let defaults = RawForwardOptions::new(&self.url);
        Some(RawForwardOptions {
            max_queued_bytes: self
                .write_queue_max_bytes
                .unwrap_or(defaults.max_queued_bytes),
            concurrency: self.write_concurrency.unwrap_or(defaults.concurrency),
            ..defaults
        })
    }

    /// Checks that it can answer queries in `language`, those of `queries`
    /// ("the workload").
    pub(crate) fn ensure_answers(
        &self,
        language: &QueryLanguage,
        queries: &str,
    ) -> anyhow::Result<()> {
        let (answers, answered) = match self.database_type {
            DatabaseType::Prometheus | DatabaseType::VictoriaMetrics => {
                ("PromQL", language.reads_time_series())
            }
            DatabaseType::ClickHouse => ("SQL", !language.reads_time_series()),
        };
        anyhow::ensure!(
            answered,
            "existing_database.type: this database answers {answers}, and the queries of \
             {queries} are in another language"
        );
        Ok(())
    }

    /// Checks its keys against each other and against `data_sources`.
    fn validate(&self, data_sources: &[DataSource]) -> anyhow::Result<()> {
        let is_http = self.url.parse::<axum::http::Uri>().is_ok_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https")) && uri.host().is_some()
        });
        anyhow::ensure!(
            is_http,
            "existing_database.url: {:?} is not an HTTP URL",
            self.url
        );
        anyhow::ensure!(
            self.timeout_seconds > 0,
            "existing_database.timeout_seconds: needs at least 1 second"
        );
        anyhow::ensure!(
            self.write_concurrency != Some(0),
            "existing_database.write_concurrency: needs at least 1"
        );
        anyhow::ensure!(
            self.database.is_none() || self.database_type == DatabaseType::ClickHouse,
            "existing_database.database: only type `clickhouse` has it"
        );
        match self.ingest_through {
            None => anyhow::bail!(
                "existing_database.ingest_through is missing. Set it to\n  \
                 asapdb             if your data sources send samples to AsapDB, which writes \
                 them to the existing database\n  \
                 existing_database  if the existing database already gets the samples and sends \
                 AsapDB a copy"
            ),
            Some(IngestThrough::AsapDB) => {
                anyhow::ensure!(
                    self.database_type == DatabaseType::VictoriaMetrics,
                    "existing_database.ingest_through: `asapdb` is supported only with type \
                     `victoriametrics`"
                );
                anyhow::ensure!(
                    matches!(data_sources, [DataSource::PrometheusRemoteWrite {}]),
                    "existing_database.ingest_through: `asapdb` needs `prometheus_remote_write` to \
                     be the only data source: only its requests are written to the existing \
                     database"
                );
            }
            Some(IngestThrough::ExistingDatabase) => {
                for (key, is_set) in [
                    (
                        "write_queue_max_bytes",
                        self.write_queue_max_bytes.is_some(),
                    ),
                    ("write_concurrency", self.write_concurrency.is_some()),
                ] {
                    anyhow::ensure!(
                        !is_set,
                        "existing_database.{key}: needs `ingest_through: asapdb`; AsapDB writes \
                         nothing to this database"
                    );
                }
            }
        }
        Ok(())
    }
}

/// Lateness, the first window, and back-pressure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct IngestSettings {
    /// How long after the newest sample passes a window's end it is
    /// refreshed. While no sample arrives, event time is taken to advance
    /// with the wall clock: a window closes once no sample has come for its
    /// end less the newest sample time, plus this, plus 1 s.
    pub allowed_lateness_ms: u64,
    /// Samples further ahead of the wall clock than this are dropped.
    pub max_future_ms: u64,
    /// Where the producers' stream starts (ms since the epoch): every raw
    /// sample at or after it is written to the server, so a first window
    /// that starts at or after it is complete and is refreshed. By default
    /// the first window each refresh group sees is skipped. With view
    /// persistence, any start on a data directory that ever held view data
    /// is a restart, whatever the plan or stream start: its first window is
    /// skipped (the samples before the restart are gone), so start a new
    /// stream on an empty directory. With `storage.persist_views: false` a
    /// restart cannot be detected: remove this key when restarting a stream
    /// that has already begun.
    pub stream_start_ms: Option<i64>,
    /// Samples queued for one ingest thread beyond which writes get 503.
    pub max_queued_samples: u64,
    /// Windows closed and not yet refreshed beyond which ingestion waits
    /// (and writes then get 503).
    pub max_precompute_backlog_windows: usize,
}

impl Default for IngestSettings {
    fn default() -> Self {
        let (ingestion, engine) = (IngestionOptions::default(), EngineOptions::default());
        Self {
            allowed_lateness_ms: ingestion.allowed_lateness_ms,
            max_future_ms: ingestion.max_future_ms,
            stream_start_ms: None,
            max_queued_samples: engine.max_queued_samples,
            max_precompute_backlog_windows: engine.max_precompute_backlog,
        }
    }
}

/// The data directory and the views in it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct StorageSettings {
    /// The directory the server keeps its files in: the views in `views/`,
    /// and the plan it made from a workload. `--data-dir` sets it. Default:
    /// `asapdb-data` in the working directory.
    pub data_dir: Option<PathBuf>,
    /// Write the views to `data_dir` and read them back at startup; `false`
    /// keeps them in memory only.
    pub persist_views: bool,
    /// How much longer than the plan's retention views and raw samples are
    /// kept, so a query this far behind the newest refreshed window is still
    /// answered.
    pub view_retention_margin_ms: u64,
    /// How often the view files are synced to disk: a refreshed window is
    /// durable within this long (0: after every window).
    pub view_sync_interval_ms: u64,
    /// Bytes of decoded view windows kept in memory; the other windows are
    /// read from the view files. 0: every read is served from the files.
    /// Default: from the cgroup's `memory.max`, or no limit. Needs
    /// `persist_views`.
    pub view_cache_max_bytes: Option<u64>,
    /// A decoded window not read for this long leaves memory (0: never).
    /// Default: 60 s, or for a view twice the newest interval between
    /// evaluations of the slowest query reading it, when that is longer and
    /// at most 30 min.
    pub view_cache_idle_ms: Option<u64>,
}

impl StorageSettings {
    /// The data directory, set or by default.
    pub fn data_dir(&self) -> &Path {
        self.data_dir.as_deref().unwrap_or(Path::new("asapdb-data"))
    }

    /// Where the views are written; `None` when they are not.
    pub(crate) fn views_dir(&self) -> Option<PathBuf> {
        self.persist_views.then(|| self.data_dir().join("views"))
    }
}

impl Default for StorageSettings {
    fn default() -> Self {
        let engine = EngineOptions::default();
        Self {
            data_dir: None,
            persist_views: true,
            view_retention_margin_ms: IngestionOptions::default().view_retention_margin_ms,
            view_sync_interval_ms: engine.view_sync_interval_ms,
            view_cache_max_bytes: None,
            view_cache_idle_ms: None,
        }
    }
}

/// The results kept between queries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct QuerySettings {
    /// Keep final query answers, so a repeated request computes only the
    /// steps not answered before.
    pub result_cache: bool,
    /// The most bytes of final query answers kept.
    pub result_cache_max_bytes: usize,
    /// The most bytes of query-time results kept.
    pub query_time_results_max_bytes: usize,
}

impl Default for QuerySettings {
    fn default() -> Self {
        let engine = EngineOptions::default();
        Self {
            result_cache: engine.result_cache,
            result_cache_max_bytes: engine.result_cache_max_bytes,
            query_time_results_max_bytes: engine.query_time_results_max_bytes,
        }
    }
}

/// How the views of a window are built.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct PrecomputeSettings {
    /// `push`: each ingest thread folds its samples into the open windows as
    /// they arrive; views that cannot be built that way, such as wider
    /// levels of a window chain, are built when their window closes.
    /// `window`: every view is built when its window closes, from the
    /// buffered raw samples.
    pub mode: PrecomputeMode,
    /// `push` only: bytes of open-window state all ingest threads may hold
    /// together. Default: no limit.
    pub memory_budget_bytes: Option<u64>,
}

impl Default for PrecomputeSettings {
    fn default() -> Self {
        Self {
            mode: PrecomputeMode::Push,
            memory_budget_bytes: None,
        }
    }
}

/// The thread pools; a pool left out is sized from the cores.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ThreadSettings {
    /// Ingest threads: each routes and appends the samples of the series
    /// hashed to it. Default: a quarter of the cores, at least 1.
    pub ingest: Option<u32>,
    /// Threads computing closed windows at once. 1 computes one window at a
    /// time. Default: a quarter of the cores, from 1 to 4.
    pub precompute: Option<u32>,
    /// Query threads, the most queries run at once. Queries may hold up to
    /// this many times `limits.max_memory_bytes_per_run`. Default: one per core.
    pub query: Option<u32>,
    /// Threads that write the view files. Default: a quarter of the cores,
    /// from 1 to 4.
    pub persist: Option<u32>,
}

/// Resource limits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LimitSettings {
    /// The most bytes one ingestion or query run may hold.
    pub max_memory_bytes_per_run: usize,
}

impl Default for LimitSettings {
    fn default() -> Self {
        Self {
            max_memory_bytes_per_run: EngineOptions::default().run_memory_limit_bytes,
        }
    }
}

/// One `--set key=value`: the setting's name in the configuration file
/// (`threads.ingest`) and its value, read as YAML.
#[derive(Debug, Clone, PartialEq)]
pub struct SettingOverride {
    key: String,
    value: Value,
}

impl FromStr for SettingOverride {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let (key, value) = text
            .split_once('=')
            .filter(|(key, _)| !key.is_empty())
            .ok_or("expected key=value, such as threads.ingest=8")?;
        Ok(Self {
            key: key.to_owned(),
            value: serde_yaml::from_str(value)
                .map_err(|error| format!("{key}: the value is not YAML: {error}"))?,
        })
    }
}

impl Settings {
    /// The settings of the configuration file at `path`, its relative paths
    /// taken from the file's directory.
    pub fn read(path: &Path) -> anyhow::Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        // A file without a key (empty, or only comments) sets nothing.
        let mut settings = serde_yaml::from_str::<Option<Self>>(&text)
            .with_context(|| format!("parsing {}", path.display()))?
            .unwrap_or_default();
        let directory = path.parent().unwrap_or(Path::new(""));
        for path in settings.paths_mut() {
            *path = directory.join(&*path);
        }
        Ok(settings)
    }

    /// Every path among the settings.
    fn paths_mut(&mut self) -> impl Iterator<Item = &mut PathBuf> {
        let PlanningSettings {
            sql_tables,
            deployment_capabilities,
            cost_inputs,
            ignore_accuracy_guarantees: _,
        } = &mut self.planning;
        [
            sql_tables,
            deployment_capabilities,
            cost_inputs,
            &mut self.storage.data_dir,
        ]
        .into_iter()
        .flatten()
        .chain(
            self.data_sources
                .iter_mut()
                .filter_map(|source| match source {
                    DataSource::File(file) => Some(&mut file.path),
                    _ => None,
                }),
        )
    }

    /// These settings with `overrides` (`--set`) in place of the ones they
    /// name, the last of a key winning.
    pub fn with_overrides(self, overrides: &[SettingOverride]) -> anyhow::Result<Self> {
        if overrides.is_empty() {
            return Ok(self);
        }
        let mut settings = serde_yaml::to_value(self)?;
        for SettingOverride { key, value } in overrides {
            let mut setting = &mut settings;
            for name in key.split('.') {
                if setting.is_null() {
                    *setting = Mapping::new().into();
                }
                setting = setting
                    .as_mapping_mut()
                    .with_context(|| {
                        format!("--set {key}: `{name}` is not in a group of settings")
                    })?
                    .entry(name.into())
                    .or_insert(Value::Null);
            }
            *setting = value.clone();
        }
        // A key without a value takes its default, as in a file.
        remove_nulls(&mut settings);
        // Read back from text, whose errors name the key they are in.
        serde_yaml::from_str(&serde_yaml::to_string(&settings)?).with_context(|| {
            let keys: Vec<&str> = overrides.iter().map(|set| set.key.as_str()).collect();
            format!("--set {}", keys.join(", --set "))
        })
    }

    /// The OTLP data source, if data is accepted from one.
    pub fn otlp(&self) -> Option<&OtlpSource> {
        self.data_sources.iter().find_map(|source| match source {
            DataSource::Otlp(otlp) => Some(otlp),
            _ => None,
        })
    }

    /// The file data source, if there is one.
    pub fn file(&self) -> Option<&FileSource> {
        self.data_sources.iter().find_map(|source| match source {
            DataSource::File(file) => Some(file),
            _ => None,
        })
    }

    /// What the planner plans for: this server's capabilities under these
    /// settings and the planner's defaults, under the files `planning` names.
    pub(crate) fn deployment_inputs(&self) -> anyhow::Result<DeploymentInputs> {
        let mut inputs = DeploymentInputs::default();
        inputs.deployment_capabilities.final_query_results_cached = self.query.result_cache;
        let planning = &self.planning;
        if let Some(path) = &planning.deployment_capabilities {
            // The file's fields over this server's own capabilities: a field
            // it leaves out keeps the server's value, not the planner's
            // default.
            let mut capabilities = serde_json::to_value(&inputs.deployment_capabilities)?;
            let given: serde_json::Value = read_json(path)?;
            if let (Some(capabilities), Some(given)) =
                (capabilities.as_object_mut(), given.as_object())
            {
                capabilities.extend(given.clone());
            }
            inputs.deployment_capabilities = serde_json::from_value(capabilities)
                .with_context(|| format!("parsing {}", path.display()))?;
        }
        if let Some(path) = &planning.cost_inputs {
            inputs.cost_inputs = read_json(path)?;
        }
        inputs.ignore_accuracy_guarantees = planning.ignore_accuracy_guarantees;
        if let Some(path) = &planning.sql_tables {
            inputs.sql_tables = read_json(path)?;
        }
        Ok(inputs)
    }

    /// The thread pools on a host with `cores` cores.
    pub fn threads_on(&self, cores: u32) -> ServerThreads {
        let defaults = ServerThreads::defaults_for_cores(cores);
        ServerThreads {
            ingest: self.threads.ingest.unwrap_or(defaults.ingest),
            precompute: self.threads.precompute.unwrap_or(defaults.precompute),
            query: self.threads.query.unwrap_or(defaults.query),
            persist: self.threads.persist.unwrap_or(defaults.persist),
        }
    }

    /// What the planner's parallelism phase parallelizes a plan for on a
    /// host with `cores` cores: as the server does, without collector views.
    pub fn parallelism_inputs(&self, cores: u32) -> ParallelismInputs {
        self.engine_options(cores).parallelism_inputs()
    }

    /// The engine's options these settings give on a host with `cores`
    /// cores.
    pub(crate) fn engine_options(&self, cores: u32) -> EngineOptions {
        let defaults = EngineOptions::default();
        let threads = self.threads_on(cores);
        EngineOptions {
            ingestion: IngestionOptions {
                allowed_lateness_ms: self.ingest.allowed_lateness_ms,
                max_future_ms: self.ingest.max_future_ms,
                stream_start_ms: self.ingest.stream_start_ms,
                view_retention_margin_ms: self.storage.view_retention_margin_ms,
                ..IngestionOptions::default()
            },
            max_queued_samples: self.ingest.max_queued_samples,
            max_precompute_backlog: self.ingest.max_precompute_backlog_windows,
            ingest_threads: threads.ingest as usize,
            precompute_threads: threads.precompute as usize,
            query_threads: threads.query as usize,
            persist_threads: threads.persist as usize,
            run_memory_limit_bytes: self.limits.max_memory_bytes_per_run,
            query_time_results_max_bytes: self.query.query_time_results_max_bytes,
            result_cache: self.query.result_cache,
            result_cache_max_bytes: self.query.result_cache_max_bytes,
            view_dir: self.storage.views_dir(),
            view_sync_interval_ms: self.storage.view_sync_interval_ms,
            view_cache_max_bytes: self.storage.view_cache_max_bytes,
            view_cache_idle_ms: self.storage.view_cache_idle_ms,
            precompute_mode: self.precompute.mode,
            precompute_memory_budget_bytes: self.precompute.memory_budget_bytes,
            ..defaults
        }
    }

    /// Checks what no single key says: that at least one data source is
    /// listed and none twice, that a file source's keys and the existing
    /// database's fit together, and that the addresses are ones.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.data_sources.is_empty(),
            "data_sources: list at least one source"
        );
        for (index, source) in self.data_sources.iter().enumerate() {
            let is_same = |other| std::mem::discriminant(other) == std::mem::discriminant(source);
            anyhow::ensure!(
                !self.data_sources[..index].iter().any(is_same),
                "data_sources: `{}` is listed twice; list each type once",
                source.type_name()
            );
            if let DataSource::File(file) = source {
                file.source()
                    .with_context(|| format!("data_sources, {}", file.path.display()))?;
                anyhow::ensure!(
                    !file.advance_watermark || self.data_sources.len() == 1,
                    "data_sources, {}: `advance_watermark` needs the file to be the only data \
                     source: it makes the other sources' samples late",
                    file.path.display()
                );
            }
        }
        for (pool, threads) in [
            ("ingest", self.threads.ingest),
            ("precompute", self.threads.precompute),
            ("query", self.threads.query),
            ("persist", self.threads.persist),
        ] {
            anyhow::ensure!(
                threads != Some(0),
                "threads.{pool}: needs at least 1 thread"
            );
        }
        listen_address("listen.http", &self.listen.http)?;
        if let Some(address) = self.otlp().and_then(|otlp| otlp.grpc_listen.as_ref()) {
            listen_address("data_sources, otlp: grpc_listen", address)?;
        }
        if let Some(database) = &self.existing_database {
            database.validate(&self.data_sources)?;
        }
        Ok(())
    }
}

/// Removes the keys without a value from the groups of `settings`.
fn remove_nulls(settings: &mut Value) {
    if let Value::Mapping(group) = settings {
        group.retain(|_, value| !value.is_null());
        group.values_mut().for_each(remove_nulls);
    }
}

/// Checks that `address` (of `key`) is `host:port`; nothing is resolved or
/// bound.
fn listen_address(key: &str, address: &str) -> anyhow::Result<()> {
    let is_address = address
        .rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok());
    anyhow::ensure!(
        is_address,
        "{key}: {address:?} is not an address to listen on (host:port)"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(dir: &Path, text: &str) -> anyhow::Result<Settings> {
        let path = dir.join("asapdb.yaml");
        std::fs::write(&path, text).unwrap();
        Settings::read(&path)
    }

    fn overrides(texts: &[&str]) -> Vec<SettingOverride> {
        texts.iter().map(|text| text.parse().unwrap()).collect()
    }

    /// A file sets what it names and leaves the rest at the defaults, its
    /// relative paths taken from its own directory; an empty file is the
    /// defaults.
    #[test]
    fn a_file_sets_what_it_names() {
        let dir = tempfile::tempdir().unwrap();
        let settings = read(
            dir.path(),
            "listen: {http: '127.0.0.1:9000'}\n\
             planning: {cost_inputs: costs.json, sql_tables: /etc/tables.json}\n\
             storage: {data_dir: data}\n\
             data_sources:\n\
             - {type: otlp, promote_resource_attributes: [host.name]}\n\
             - {type: file, path: rows.csv, metric: m, value_column: v, ts_step_ms: 1}\n",
        )
        .unwrap();
        assert_eq!(settings.listen.http, "127.0.0.1:9000");
        assert_eq!(settings.storage.data_dir(), dir.path().join("data"));
        assert_eq!(
            settings.planning.cost_inputs,
            Some(dir.path().join("costs.json"))
        );
        assert_eq!(
            settings.planning.sql_tables,
            Some("/etc/tables.json".into())
        );
        let DataSource::File(file) = &settings.data_sources[1] else {
            panic!("{:?}", settings.data_sources);
        };
        assert_eq!(file.path, dir.path().join("rows.csv"));
        assert_eq!(settings.ingest, IngestSettings::default());
        settings.validate().unwrap();
        let empty = read(dir.path(), "# nothing set\n").unwrap();
        assert_eq!(empty, Settings::default());
    }

    /// An unknown key is an error wherever it is, a source without settings
    /// included.
    #[test]
    fn an_unknown_key_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        for text in [
            "thread: {ingest: 1}",
            "threads: {ingests: 1}",
            "data_sources: [{type: prometheus_remote_write, port: 1}]",
            "data_sources: [{type: otlp, port: 1}]",
            "data_sources: [{type: kafka}]",
            "existing_database: {type: prometheus, url: 'http://a', databases: d}",
            // Settings of earlier versions.
            "storage: {label_pushdown: true}",
            "storage: {view_read: mmap}",
            "storage: {view_segment_ms: 1}",
            "storage: {max_persist_backlog_bytes: 1}",
            "query: {shared_results: true}",
            "query: {query_time_results_retention_ms: 1}",
            "query: {result_cache_bytes: 1}",
            "precompute: {push_batch_samples: 1}",
            "precompute: {push_batch_max_ms: 1}",
            "planning: {measured_operation_costs: a}",
            "data_sources: [{type: file, path: a, metric: m, value_column: v, batch_size: 1}]",
            "query_fallback: {type: prometheus, url: 'http://a'}",
        ] {
            let error = format!("{:#}", read(dir.path(), text).unwrap_err());
            assert!(error.contains("unknown"), "{text}: {error}");
        }
    }

    /// `--set` replaces one setting or a whole group over the file's, its
    /// value read as YAML and its relative paths left to the working
    /// directory.
    #[test]
    fn set_overrides_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let settings = read(dir.path(), "threads: {ingest: 2, query: 3}")
            .unwrap()
            .with_overrides(&overrides(&[
                "threads.ingest=8",
                "existing_database={type: clickhouse, url: http://ch:8123}",
                "existing_database.ingest_through=existing_database",
                "existing_database.database=metrics",
                "storage.persist_views=false",
                "planning.cost_inputs=costs.json",
            ]))
            .unwrap();
        assert_eq!(settings.threads.ingest, Some(8));
        assert_eq!(settings.threads.query, Some(3));
        assert!(!settings.storage.persist_views);
        assert_eq!(settings.planning.cost_inputs, Some("costs.json".into()));
        assert_eq!(
            settings.existing_database,
            Some(ExistingDatabase {
                database: Some("metrics".into()),
                ..ExistingDatabase::new(DatabaseType::ClickHouse, "http://ch:8123")
            })
        );
        for (set, expected) in [
            ("threads.ingests=8", "unknown field `ingests`"),
            ("threads.ingest=many", "threads.ingest"),
            ("listen.http.port=1", "`port` is not in a group"),
        ] {
            let error = Settings::default()
                .with_overrides(&overrides(&[set]))
                .unwrap_err();
            let error = format!("{error:#}");
            assert!(error.contains(expected), "{set}: {error}");
        }
        assert!("threads.ingest".parse::<SettingOverride>().is_err());
    }

    /// A key without a value takes its default, in the file and with `--set`.
    #[test]
    fn a_key_without_a_value_takes_its_default() {
        let dir = tempfile::tempdir().unwrap();
        for key in ["threads", "existing_database", "storage.data_dir"] {
            let text = key.replace('.', ": {") + if key.contains('.') { ": }" } else { ":" };
            assert_eq!(
                read(dir.path(), &text).unwrap(),
                Settings::default(),
                "{text}"
            );
            let set = Settings::default().with_overrides(&overrides(&[&format!("{key}=")]));
            assert_eq!(set.unwrap(), Settings::default(), "{key}=");
        }
    }

    /// What no single key says is checked: the sources listed, a file
    /// source's keys together, addresses and URLs.
    #[test]
    fn validate_refuses_settings_that_do_not_fit() {
        for (set, expected) in [
            ("data_sources=[]", "at least one source"),
            (
                "data_sources=[{type: otlp}, {type: otlp}]",
                "`otlp` is listed twice",
            ),
            (
                "data_sources=[{type: otlp}, {type: file, path: a, metric: m, value_column: v, \
                 timestamp_column: t, advance_watermark: true}]",
                "`advance_watermark` needs the file to be the only data source",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v, \
                 timestamp_column: t, start_ts_ms: 1}]",
                "`start_ts_ms`",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v, \
                 timestamp_column: t, ts_step_ms: 1}]",
                "`ts_step_ms`",
            ),
            ("threads.ingest=0", "threads.ingest"),
            ("threads.persist=0", "threads.persist"),
            (
                "existing_database={type: prometheus, url: 'http://a', \
                 ingest_through: existing_database, timeout_seconds: 0}",
                "existing_database.timeout_seconds",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v}]",
                "`ts_step_ms` is required",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v, format: json}]",
                "requires `timestamp_column`",
            ),
            ("listen.http=not-an-address", "listen.http"),
            (
                "existing_database={type: prometheus, url: prometheus}",
                "existing_database.url",
            ),
        ] {
            let settings = Settings::default()
                .with_overrides(&overrides(&[set]))
                .unwrap();
            let error = format!("{:#}", settings.validate().unwrap_err());
            assert!(error.contains(expected), "{set}: {error}");
        }
    }
}
