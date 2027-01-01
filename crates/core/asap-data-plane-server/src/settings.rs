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
    /// When you stop the server (SIGTERM or SIGINT), it first finishes its
    /// work: it writes its last windows to disk, it sends to the existing
    /// database the writes that it accepted but has not sent yet, and it
    /// answers the requests in progress. This setting is the longest time, in
    /// seconds, that this may take. Windows and writes that are left then are
    /// lost; the log says how many, and the server exits with status 1. Raise
    /// it when that happens; stopping the server can then take longer.
    pub shutdown_timeout_seconds: u64,
    pub log: LogSettings,
    pub planning: PlanningSettings,
    pub listen: ListenSettings,
    /// The ways in which samples reach AsapDB, one entry per source, each with
    /// its `type`. AsapDB accepts samples from these sources only.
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

/// What the server writes to its log.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LogSettings {
    /// How much the server logs: `error` (the least), `warn`, `info`, `debug`
    /// or `trace` (the most). Use `debug` to investigate a problem; the log
    /// then gets much larger. The environment variable `RUST_LOG` overrides
    /// this setting.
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

/// What the planner takes into account when it makes a plan. `asapdb plan` uses
/// these settings, and so does a server that is given a workload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct PlanningSettings {
    /// Needed when the workload has SQL queries: a JSON file with the tables
    /// that they read. It is a list such as `[{"name": "cpu_usage",
    /// "time_column": "time", "label_columns": ["host"]}]`. Each table holds
    /// the samples of the metric with the same name, and their values are in
    /// the column `value`.
    pub sql_tables: Option<PathBuf>,
    /// A JSON file that says what the planner may use: whether AsapDB may keep
    /// raw samples, which kinds of sketches it may keep (a sketch is a small
    /// summary of many samples that gives approximate answers), and rules for
    /// what a plan must not contain. The
    /// [format](../api-reference/formats/deployment-capabilities.md) lists the
    /// fields. Without a file, or for a field that the file leaves out, the
    /// planner may use all that this server can do. Set it to rule something
    /// out; the plan can then cost more.
    pub deployment_capabilities: Option<PathBuf>,
    /// A JSON file with the numbers by which the planner compares plans: the
    /// price of CPU work, memory and disk, the speed of the machine, and the
    /// measured time of each operation. Without a file, or for a field that the
    /// file leaves out, the planner uses built-in values. Set it when you know
    /// the prices or have measured the times on your own machine; you must
    /// measure them again when the machine changes. The repository has files to
    /// start from, in `tools/planner/dag-viewer/cost-inputs/`.
    pub cost_inputs: Option<PathBuf>,
    /// The planner normally accepts only a plan that is proven to meet the
    /// accuracy target of every query. With `true`, the planner skips this
    /// check and takes the cheapest plan. Set it when no plan meets the targets
    /// and a rough answer is good enough; answers can then miss their targets.
    pub ignore_accuracy_guarantees: bool,
}

/// The address on which the server can be reached.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ListenSettings {
    /// The address and port of the server, for writes, queries, its status and
    /// its metrics. `--listen` sets it.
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
    /// Prometheus, or another sender of Prometheus Remote Write 1.0, sends its
    /// samples to `POST /api/v1/write`.
    PrometheusRemoteWrite {},
    /// vmagent sends its samples to `POST /api/v1/import` in VictoriaMetrics'
    /// own Remote Write protocol: the message of Prometheus Remote Write 1.0,
    /// compressed with zstd. Start vmagent with
    /// `-remoteWrite.url=http://<server>:8088/api/v1/import` and
    /// `-remoteWrite.forceVMProto=true`.
    #[serde(rename = "victoriametrics_remote_write")]
    VictoriaMetricsRemoteWrite {},
    /// OpenTelemetry senders send their metrics to `POST /v1/metrics` (OTLP
    /// over HTTP) and, if you set `grpc_listen`, over gRPC.
    Otlp(OtlpSource),
    /// AsapDB reads the samples from a CSV or JSON-lines file, once, when the
    /// server starts. The server already answers queries while it reads. A row
    /// that AsapDB cannot read stops the server.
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
    /// The address on which AsapDB also accepts OTLP over gRPC, usually
    /// `0.0.0.0:4317`. Default: no gRPC.
    pub grpc_listen: Option<String>,
    /// An OpenTelemetry sender describes itself with resource attributes, such
    /// as `service.name` or `k8s.namespace.name`. By default, AsapDB uses only
    /// three of them, as the labels `job` (from `service.namespace` and
    /// `service.name`) and `instance` (from `service.instance.id`). The
    /// attributes that you list here become labels of every series too. Set it
    /// when your queries filter or group by such an attribute; there can then
    /// be more series, which take more memory. With `--collector-views`, AsapDB
    /// takes the list from that file, and the server does not start if you give
    /// a different list here.
    pub promote_resource_attributes: Vec<String>,
}

/// The rows of a `file` source handed to the engine at once.
const FILE_BATCH_ROWS: usize = 1000;

/// The `file` data source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FileSource {
    /// The file to read.
    pub path: PathBuf,
    /// `csv`: the first row names the columns. `json`: each line is one JSON
    /// object.
    #[serde(default)]
    pub format: FileFormat,
    /// The name of the metric that all samples of the file belong to.
    pub metric: String,
    /// The column with the value of each sample.
    pub value_column: String,
    /// The columns that become labels.
    #[serde(default)]
    pub label_columns: Vec<String>,
    /// The column with the time of each row. In a CSV file, a time is a whole
    /// number of milliseconds. In a JSON file, it is a whole number in
    /// `timestamp_unit` or a UTC time such as `2026-01-31 12:00:00`. A JSON
    /// file needs this setting. For a CSV file without such a column, set
    /// `time_between_rows_ms`.
    #[serde(default)]
    pub timestamp_column: Option<String>,
    /// JSON only: the unit of times given as numbers, `seconds` (the default)
    /// or `milliseconds`.
    #[serde(default)]
    pub timestamp_unit: Option<TimestampUnit>,
    /// CSV without `timestamp_column` only: the time of the first row, as Unix
    /// time in milliseconds. Default: 0.
    #[serde(default)]
    pub first_row_time_ms: Option<i64>,
    /// CSV without `timestamp_column` only, and required there: the time
    /// between one row and the next, in milliseconds.
    #[serde(default)]
    pub time_between_rows_ms: Option<i64>,
    /// After the end of a window, AsapDB normally waits for late samples before
    /// it computes the window. With `true`, AsapDB does not wait at the end of
    /// the file: once it has read the last row, it computes every window up to
    /// the newest sample in the file. Set it when the file holds all the data.
    /// It needs the file to be the only data source, because samples of other
    /// sources would then count as late.
    #[serde(default)]
    pub close_windows_at_end_of_file: bool,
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
    Milliseconds,
}

impl FileSource {
    /// The file adapter's description of the file; `Err` for keys that do not
    /// fit together.
    pub fn adapter_source(&self) -> anyhow::Result<asap_ingest_file::FileSource> {
        use asap_ingest_file::{CsvTimestamps, FileFormat as Format, TimestampUnit as Unit};
        for (key, is_set) in [
            ("first_row_time_ms", self.first_row_time_ms.is_some()),
            ("time_between_rows_ms", self.time_between_rows_ms.is_some()),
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
                    start_ms: self.first_row_time_ms.unwrap_or(0),
                    step_ms: self
                        .time_between_rows_ms
                        .context("`time_between_rows_ms` is required without `timestamp_column`")?,
                },
            },
            (FileFormat::Json, Some(timestamp_col)) => Format::JsonLines {
                timestamp_col,
                timestamp_unit: match self.timestamp_unit {
                    None | Some(TimestampUnit::Seconds) => Unit::Seconds,
                    Some(TimestampUnit::Milliseconds) => Unit::Millis,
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

/// The database that AsapDB runs in front of. AsapDB passes the queries that
/// its plan does not answer on to this database. Unless the database is
/// ClickHouse, AsapDB also passes on every other request that it does not serve
/// itself, such as `/api/v1/labels`. Without this group, AsapDB refuses them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ExistingDatabase {
    /// `prometheus` or `victoriametrics` for PromQL queries, `clickhouse` for
    /// SQL queries.
    #[serde(rename = "type")]
    pub database_type: DatabaseType,
    /// The base URL of the database, for example `http://prometheus:9090`. For
    /// ClickHouse, the URL of its HTTP interface.
    pub url: String,
    /// Where your senders send their samples. `existing_database`: to the
    /// existing database, which sends AsapDB a copy. Choose this when that
    /// database already receives the samples. `asapdb`: to AsapDB, which also
    /// writes them to the existing database. Choose this when your senders can
    /// send to one address only. It needs the type `victoriametrics`, and
    /// `prometheus_remote_write` as the only data source: AsapDB passes each
    /// write on unchanged, as Prometheus Remote Write to `/api/v1/write`, and
    /// VictoriaMetrics is the only database for which it supports that.
    #[cfg_attr(test, schemars(required))]
    pub ingest_through: Option<IngestThrough>,
    /// How long, in seconds, AsapDB waits for the existing database when it
    /// passes a request on: until the response begins, and then for each next
    /// part of it. The time that the client takes to send its request or to
    /// read the response does not count. When the database takes longer, the
    /// client gets 502, or a response that breaks off if it had already begun.
    /// Raise it when slow queries fail with 502; a client then waits longer
    /// when the database hangs.
    #[serde(default = "default_existing_database_timeout_seconds")]
    pub timeout_seconds: u64,
    /// `clickhouse` only: the ClickHouse database in which the queries run.
    /// Default: `default`.
    #[serde(default)]
    pub database: Option<String>,
    /// Only with `ingest_through: asapdb`. AsapDB keeps samples in memory until
    /// the existing database takes them. This setting limits that memory. At
    /// the limit, AsapDB answers new writes with 503. Default: 268435456 (256
    /// MiB). Raise it when writes get 503 while the existing database is slow
    /// or down for a short time; the waiting samples take more memory, and more
    /// of them are lost if AsapDB is killed.
    #[serde(default)]
    pub write_queue_max_bytes: Option<u64>,
    /// Only with `ingest_through: asapdb`: how many write requests AsapDB sends
    /// to the existing database at the same time. Default: 4. Raise it when the
    /// metric `asap_raw_forward_queued_bytes` keeps growing while the existing
    /// database is not busy; that database then has more work at once.
    #[serde(default)]
    pub max_concurrent_writes: Option<usize>,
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

/// The longest timeout a setting takes, one year: a much longer one does not
/// fit in the clock's time.
const MAX_TIMEOUT_SECONDS: u64 = 365 * 24 * 60 * 60;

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
            max_concurrent_writes: None,
        }
    }

    /// Its URL without a user name and password, for the log.
    pub fn url_without_credentials(&self) -> String {
        asap_ingest_engine::url_without_credentials(&self.url)
    }

    pub(crate) fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_seconds)
    }

    /// How accepted writes reach it; `None` when AsapDB writes no samples to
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
            concurrency: self.max_concurrent_writes.unwrap_or(defaults.concurrency),
            ..defaults
        })
    }

    /// Checks that it can answer queries in `language`. The error says whose
    /// they are: `asked_by`, such as "the workload".
    pub(crate) fn ensure_answers(
        &self,
        language: &QueryLanguage,
        asked_by: &str,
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
             {asked_by} are in another language"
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
            "existing_database.url: not an HTTP URL, such as http://prometheus:9090"
        );
        anyhow::ensure!(
            !self.url.contains(['?', '#']),
            "existing_database.url: has a `?` or a `#`; AsapDB adds the path of each request to \
             this URL, so it must end before them"
        );
        anyhow::ensure!(
            (1..=MAX_TIMEOUT_SECONDS).contains(&self.timeout_seconds),
            "existing_database.timeout_seconds: needs 1 second to {MAX_TIMEOUT_SECONDS} (one year)"
        );
        anyhow::ensure!(
            self.max_concurrent_writes != Some(0),
            "existing_database.max_concurrent_writes: needs at least 1"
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
                    (
                        "max_concurrent_writes",
                        self.max_concurrent_writes.is_some(),
                    ),
                ] {
                    anyhow::ensure!(
                        !is_set,
                        "existing_database.{key}: needs `ingest_through: asapdb`; AsapDB writes \
                         no samples to this database"
                    );
                }
            }
        }
        Ok(())
    }
}

/// How AsapDB handles late samples, its first window, and more samples than it
/// can process.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct IngestSettings {
    /// Samples can arrive late, so AsapDB does not compute a window at the
    /// moment it ends. This setting is the time, in milliseconds, that it waits
    /// first. When no more samples arrive, AsapDB uses its own clock to tell
    /// that the time is over. A sample that arrives even later is added to the
    /// finished window, but the answers given before were computed without it.
    /// If AsapDB no longer keeps the window, the sample is dropped. Raise it
    /// when many samples arrive that late; the results of every window are then
    /// ready that much later.
    pub allowed_lateness_ms: u64,
    /// AsapDB drops a sample whose time is more than this many milliseconds
    /// ahead of the server's clock, because one such sample could end windows
    /// too early. Raise it when the clock of a sender runs ahead and AsapDB
    /// drops its samples; a sample with a wrong time can then make the samples
    /// of other senders late.
    pub max_future_ms: u64,
    /// A server usually starts in the middle of a window. It may have missed
    /// samples of that window, so it does not compute it, and the plan does not
    /// answer queries for it. After a restart, or with an existing database, the
    /// plan does not answer a query that reads raw samples either, until all of
    /// them were taken more than `allowed_lateness_ms` after the first sample
    /// that arrived. If AsapDB receives your data from its very first sample on,
    /// set this to the time of that sample (Unix time in milliseconds), and
    /// AsapDB computes the window that contains it too, and answers from the
    /// first query on. Do not set it when your senders already sent samples
    /// before the server started: the first answers are then wrong, and nothing
    /// tells you. After a restart, AsapDB skips the first window and waits for
    /// complete raw samples also with this setting, because samples were lost.
    /// Keep the same value at every start: when you add, change or remove this
    /// setting later, AsapDB stops using the views that it has stored. Remove it
    /// before a restart that AsapDB cannot recognize
    /// ([when this is](../user-guide/operate/configuration.md#the-first-window)).
    pub first_sample_timestamp_ms: Option<i64>,
    /// Each ingest thread has a queue of samples that it has not processed yet.
    /// This setting limits the number of samples in one queue. AsapDB answers a
    /// write that does not fit with 503, and the sender can send it again.
    /// Raise it when short bursts of writes get 503; the waiting samples take
    /// more memory.
    pub max_queued_samples_per_thread: u64,
    /// When a time window ends, AsapDB computes its views. This setting limits
    /// how many ended windows may wait for that computation. At the limit,
    /// AsapDB takes no more samples from its queues until it catches up, and it
    /// answers new writes with 503 when a queue is full. Raise it when many
    /// windows end at the same time and writes get 503; the waiting windows
    /// take more memory.
    pub max_queued_windows: usize,
}

impl Default for IngestSettings {
    fn default() -> Self {
        let (ingestion, engine) = (IngestionOptions::default(), EngineOptions::default());
        Self {
            allowed_lateness_ms: ingestion.allowed_lateness_ms,
            max_future_ms: ingestion.max_future_ms,
            first_sample_timestamp_ms: None,
            max_queued_samples_per_thread: engine.max_queued_samples,
            max_queued_windows: engine.max_precompute_backlog,
        }
    }
}

/// Where AsapDB stores the views, and how long it keeps them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct StorageSettings {
    /// The directory in which the server keeps its files: the views, and the
    /// plan that it made from a workload. Only one server at a time can use a
    /// directory. `--data-dir` sets it. Default: `asapdb-data` in the working
    /// directory.
    pub data_dir: Option<PathBuf>,
    /// AsapDB stores the views on disk and reads them back when it starts. With
    /// `false`, AsapDB keeps the views only in memory, and a restart loses
    /// them. Set it to `false` when nothing needs to survive a restart, for
    /// example in a test; all views must then fit in memory.
    pub persist_views: bool,
    /// AsapDB deletes views and samples when the planned queries no longer need
    /// them. This setting keeps them for this many milliseconds longer, so that
    /// the plan can also answer a query for a time slightly in the past. Raise
    /// it when the plan does not answer such queries; the views and samples
    /// then take more memory and disk.
    pub extra_retention_ms: u64,
    /// AsapDB writes new views to files. At this interval, in milliseconds, it
    /// makes sure that they have reached the disk. A power failure can lose the
    /// views written since the last time. 0: after every window. Default: 5000.
    /// Raise it when this slows down a busy disk; a power failure can then lose
    /// more. Only with `persist_views: true`.
    pub view_sync_interval_ms: Option<u64>,
    /// AsapDB stores the views on disk and keeps copies in memory, so that
    /// queries are faster. This setting limits the memory that the copies take.
    /// 0: every query reads from disk. Default: AsapDB works out a limit from
    /// the memory limit of its container (the cgroup's `memory.max`); without
    /// one, there is no limit. Lower it when the machine runs out of memory;
    /// queries then read from disk more often and are slower. Only with
    /// `persist_views: true`.
    pub view_cache_max_bytes: Option<u64>,
    /// AsapDB stores the views on disk. When a query reads the view of a
    /// window, a copy stays in memory, so that the next read is faster. This
    /// setting says how long, in milliseconds, the copy stays after it was last
    /// read; every read starts the time again. Then only the copy in memory
    /// goes away: the stored view stays on disk. If you do not set it, the time
    /// is 1 minute, or twice the interval of a query that repeats regularly, at
    /// most 30 minutes. If you set it, your value applies to every copy. 0: no
    /// time limit. Raise it when a query that is asked only now and then is
    /// slow each time; more memory is then used
    /// ([example](../user-guide/operate/configuration.md#how-long-views-stay-in-memory)).
    /// Only with `persist_views: true`.
    pub view_cache_retention_period_ms: Option<u64>,
}

impl StorageSettings {
    /// The data directory, set or by default.
    pub fn data_dir(&self) -> &Path {
        self.data_dir.as_deref().unwrap_or(Path::new("asapdb-data"))
    }
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            data_dir: None,
            persist_views: true,
            extra_retention_ms: IngestionOptions::default().view_retention_margin_ms,
            view_sync_interval_ms: None,
            view_cache_max_bytes: None,
            view_cache_retention_period_ms: None,
        }
    }
}

/// The results that AsapDB keeps in memory to answer later queries faster.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct QuerySettings {
    /// AsapDB keeps the answers of queries. When a query is repeated, AsapDB
    /// computes only the times that it has not answered before. Set it to
    /// `false` to save this memory when the same query is rarely repeated for
    /// the same times; AsapDB then computes every query in full. The planner
    /// takes this setting into account. So when you change it, a server that is
    /// given a workload makes a new plan at the next start, and if the new plan
    /// differs, the views stored for the old one are no longer used.
    pub result_cache: bool,
    /// The most memory that the answers kept by `result_cache` may take. At the
    /// limit, AsapDB drops the answers that were not used for the longest time.
    /// Default: 268435456 (256 MiB). Lower it when the machine runs out of
    /// memory; AsapDB then computes more repeated queries again. Only with
    /// `result_cache: true`.
    pub result_cache_max_bytes: Option<usize>,
    /// Several planned queries can need the same intermediate result. AsapDB
    /// then computes it once and keeps it in memory for the others. This
    /// setting limits the memory that these results take. At the limit, AsapDB
    /// drops the oldest ones. Lower it when the machine runs out of memory;
    /// AsapDB then computes some of these results more than once.
    pub shared_results_max_bytes: usize,
}

impl Default for QuerySettings {
    fn default() -> Self {
        let engine = EngineOptions::default();
        Self {
            result_cache: engine.result_cache,
            result_cache_max_bytes: None,
            shared_results_max_bytes: engine.query_time_results_max_bytes,
        }
    }
}

/// How AsapDB computes the views of a window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct PrecomputeSettings {
    /// Keep the default:
    /// [#1303](https://github.com/ProjectASAP/AsapDB/issues/1303) will remove
    /// this setting. `push`: AsapDB adds each sample to the views when the
    /// sample arrives, where the plan allows it. `window`: AsapDB keeps the
    /// samples of a window and computes the views when the window ends.
    pub mode: PrecomputeMode,
    /// Only with `mode: push`. AsapDB builds the views of a window in memory
    /// until the window has ended and is computed. This setting limits that
    /// memory. If the limit is reached while an earlier window is about to be
    /// finished, AsapDB waits for that, because it frees memory. Otherwise it
    /// gives up the window whose views take the most memory: the plan does not
    /// answer queries that need this window. Other windows are not affected.
    /// Default: no limit. Set it when these views could use up the machine's
    /// memory.
    pub max_memory_bytes: Option<u64>,
}

impl Default for PrecomputeSettings {
    fn default() -> Self {
        Self {
            mode: PrecomputeMode::Push,
            max_memory_bytes: None,
        }
    }
}

/// How many threads AsapDB uses for each kind of work. The defaults depend on
/// the number of CPU cores.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ThreadSettings {
    /// The threads that take in samples. Each series belongs to one of them.
    /// Default: a quarter of the cores, at least 1. Raise it when writes get
    /// 503 while the CPU is not busy; less CPU is then left for queries.
    pub ingest: Option<u32>,
    /// The threads that compute the views of ended windows. Default: a quarter
    /// of the cores, at least 1 and at most 4. Raise it when `windows waiting`
    /// in `asapdb status` keeps growing; less CPU is then left for writes and
    /// queries.
    pub precompute: Option<u32>,
    /// The threads that run queries. This is also how many queries run at the
    /// same time; the others wait. Default: one per core. Lower it when queries
    /// take the CPU that writes need; more queries then wait.
    pub query: Option<u32>,
    /// The threads that write views to disk. Default: a quarter of the cores,
    /// at least 1 and at most 4. Raise it when the metric
    /// `asap_persist_backlog_windows` keeps growing while the disk is not busy;
    /// more CPU then goes to writing files. Only with `storage.persist_views:
    /// true`.
    pub persist: Option<u32>,
}

/// Limits that protect the machine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LimitSettings {
    /// The most memory that one computation may use: that of one query (for a
    /// range query, of each of its points in time), or that of one window. One
    /// that needs more fails. The limit is for each of them, not for all
    /// together: up to `threads.query` queries, and several windows, are
    /// computed at the same time, so they can take several times this value.
    /// `precompute.max_memory_bytes` is different: it limits the memory of all
    /// windows whose views AsapDB builds while samples arrive, together. Raise
    /// it when a query or a window fails with `execution memory limit
    /// exceeded`.
    pub max_memory_bytes_per_run: usize,
}

impl Default for LimitSettings {
    fn default() -> Self {
        Self {
            max_memory_bytes_per_run: EngineOptions::default().run_memory_limit_bytes,
        }
    }
}

/// The text of `error` without the user name and password of a URL it quotes:
/// a URL in the wrong place, such as `existing_database: http://user:password@host`,
/// is quoted whole.
fn hide_password(error: &serde_yaml::Error) -> String {
    let text = error.to_string();
    let quote = text.find(['"', '`']);
    match (quote, text.rfind('@')) {
        (Some(quote), Some(at)) if quote < at => {
            format!("{}…{}", &text[..=quote], &text[at..])
        }
        _ => text,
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
            value: serde_yaml::from_str(value).map_err(|error| {
                format!("{key}: the value is not YAML: {}", hide_password(&error))
            })?,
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
            .map_err(|error| anyhow::Error::msg(hide_password(&error)))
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
        serde_yaml::from_str(&serde_yaml::to_string(&settings)?)
            .map_err(|error| anyhow::Error::msg(hide_password(&error)))
            .with_context(|| {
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
            let serde_json::Value::Object(given) = given else {
                anyhow::bail!("{}: expected a JSON object", path.display());
            };
            if let Some(capabilities) = capabilities.as_object_mut() {
                capabilities.extend(given);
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
    /// cores, but where the views are written, which the data directory says.
    pub(crate) fn engine_options(&self, cores: u32) -> EngineOptions {
        let defaults = EngineOptions::default();
        let threads = self.threads_on(cores);
        EngineOptions {
            ingestion: IngestionOptions {
                allowed_lateness_ms: self.ingest.allowed_lateness_ms,
                max_future_ms: self.ingest.max_future_ms,
                stream_start_ms: self.ingest.first_sample_timestamp_ms,
                view_retention_margin_ms: self.storage.extra_retention_ms,
                ..IngestionOptions::default()
            },
            max_queued_samples: self.ingest.max_queued_samples_per_thread,
            max_precompute_backlog: self.ingest.max_queued_windows,
            ingest_threads: threads.ingest as usize,
            precompute_threads: threads.precompute as usize,
            query_threads: threads.query as usize,
            persist_threads: threads.persist as usize,
            run_memory_limit_bytes: self.limits.max_memory_bytes_per_run,
            query_time_results_max_bytes: self.query.shared_results_max_bytes,
            result_cache: self.query.result_cache,
            result_cache_max_bytes: self
                .query
                .result_cache_max_bytes
                .unwrap_or(defaults.result_cache_max_bytes),
            view_sync_interval_ms: self
                .storage
                .view_sync_interval_ms
                .unwrap_or(defaults.view_sync_interval_ms),
            view_cache_max_bytes: self.storage.view_cache_max_bytes,
            view_cache_retention_period_ms: self.storage.view_cache_retention_period_ms,
            precompute_mode: self.precompute.mode,
            precompute_memory_budget_bytes: self.precompute.max_memory_bytes,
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
                file.adapter_source()
                    .with_context(|| format!("data_sources, {}", file.path.display()))?;
                anyhow::ensure!(
                    !file.close_windows_at_end_of_file || self.data_sources.len() == 1,
                    "data_sources, {}: `close_windows_at_end_of_file` needs the file to be the only data \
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
        anyhow::ensure!(
            self.limits.max_memory_bytes_per_run > 0,
            "limits.max_memory_bytes_per_run: needs at least 1 byte"
        );
        anyhow::ensure!(
            self.ingest.max_queued_windows > 0,
            "ingest.max_queued_windows: needs at least 1"
        );
        let (storage, query, precompute) = (&self.storage, &self.query, &self.precompute);
        let persists = (
            storage.persist_views,
            "`storage.persist_views: true`; without it, every view stays in memory",
        );
        // A setting that has no effect without another one.
        for (key, is_set, (has_effect, needed)) in [
            (
                "storage.view_sync_interval_ms",
                storage.view_sync_interval_ms.is_some(),
                persists,
            ),
            (
                "storage.view_cache_max_bytes",
                storage.view_cache_max_bytes.is_some(),
                persists,
            ),
            (
                "storage.view_cache_retention_period_ms",
                storage.view_cache_retention_period_ms.is_some(),
                persists,
            ),
            ("threads.persist", self.threads.persist.is_some(), persists),
            (
                "query.result_cache_max_bytes",
                query.result_cache_max_bytes.is_some(),
                (query.result_cache, "`query.result_cache: true`"),
            ),
            (
                "precompute.max_memory_bytes",
                precompute.max_memory_bytes.is_some(),
                (
                    precompute.mode == PrecomputeMode::Push,
                    "`precompute.mode: push`",
                ),
            ),
        ] {
            anyhow::ensure!(!is_set || has_effect, "{key}: needs {needed}");
        }
        anyhow::ensure!(
            self.shutdown_timeout_seconds <= MAX_TIMEOUT_SECONDS,
            "shutdown_timeout_seconds: at most {MAX_TIMEOUT_SECONDS} (one year)"
        );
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
             - {type: file, path: rows.csv, metric: m, value_column: v, time_between_rows_ms: 1}\n",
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
            // Fixed in the code, so not settings.
            "storage: {label_pushdown: true}",
            "storage: {view_read: mmap}",
            "storage: {view_segment_ms: 1}",
            "storage: {max_persist_backlog_bytes: 1}",
            "query: {shared_results: true}",
            "query: {query_time_results_retention_ms: 1}",
            "precompute: {push_batch_samples: 1}",
            "precompute: {push_batch_max_ms: 1}",
            "planning: {measured_operation_costs: a}",
            "data_sources: [{type: file, path: a, metric: m, value_column: v, batch_size: 1}]",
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
                 timestamp_column: t, close_windows_at_end_of_file: true}]",
                "`close_windows_at_end_of_file` needs the file to be the only data source",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v, \
                 timestamp_column: t, first_row_time_ms: 1}]",
                "`first_row_time_ms`",
            ),
            (
                "data_sources=[{type: file, path: a, metric: m, value_column: v, \
                 timestamp_column: t, time_between_rows_ms: 1}]",
                "`time_between_rows_ms`",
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
                "`time_between_rows_ms` is required",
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
            (
                "existing_database={type: prometheus, url: 'http://u:secret@a?b'}",
                "existing_database.url",
            ),
            (
                "existing_database={type: prometheus, url: 'http://a', \
                 ingest_through: existing_database, timeout_seconds: 18446744073709551615}",
                "existing_database.timeout_seconds",
            ),
            (
                "shutdown_timeout_seconds=18446744073709551615",
                "shutdown_timeout_seconds",
            ),
        ] {
            let settings = Settings::default()
                .with_overrides(&overrides(&[set]))
                .unwrap();
            let error = format!("{:#}", settings.validate().unwrap_err());
            assert!(error.contains(expected), "{set}: {error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

    /// A database URL in the wrong place is an error that does not show its
    /// password, from `--set` and from a file.
    #[test]
    fn an_error_does_not_show_a_password() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("asapdb.yaml");
        for (set, file) in [
            (
                "existing_database=http://u:secret@h:9090",
                "existing_database: http://u:secret@h:9090",
            ),
            (
                "existing_database=u:secret@h:9090",
                "existing_database: u:secret@h:9090",
            ),
            (
                "existing_database.type=http://u:secret@h:9090",
                "existing_database: {type: 'http://u:secret@h:9090'}",
            ),
        ] {
            std::fs::write(&path, file).unwrap();
            for error in [
                Settings::default()
                    .with_overrides(&overrides(&[set]))
                    .unwrap_err(),
                Settings::read(&path).unwrap_err(),
            ] {
                let error = format!("{error:#}");
                assert!(error.contains("existing_database"), "{error}");
                assert!(error.contains("@h:9090"), "{error}");
                assert!(!error.contains("secret"), "{error}");
            }
        }
    }

    /// A deployment capabilities file that is not a JSON object is an error,
    /// not a file without limits.
    #[test]
    fn a_capabilities_file_that_is_no_object_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("capabilities.json");
        let mut settings = Settings::default();
        settings.planning.deployment_capabilities = Some(path.clone());
        for text in ["[]", "null"] {
            std::fs::write(&path, text).unwrap();
            let error = settings.deployment_inputs().unwrap_err().to_string();
            assert!(error.contains("expected a JSON object"), "{error}");
        }
        std::fs::write(&path, "{\"raw_data_retained\": false}").unwrap();
        let inputs = settings.deployment_inputs().unwrap();
        assert!(!inputs.deployment_capabilities.raw_data_retained);
    }
}
