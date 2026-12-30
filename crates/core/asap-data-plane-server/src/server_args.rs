//! The server's flags ([`ServerArgs`]): `asapdb-server` parses them, and
//! `asapdb-cli check` flattens the same struct, so a command line the server
//! takes is one `check` takes.

use std::path::PathBuf;

use crate::engine::{EngineOptions, PrecomputeMode};
use crate::DEFAULT_FORWARD_TIMEOUT;
use asap_ingest_engine::IngestionOptions;

/// Serve Remote Write ingestion and the Prometheus query API for a plan.
#[derive(clap::Args, Debug, Clone)]
pub struct ServerArgs {
    /// The plan file `asapdb-cli plan --out` wrote.
    #[arg(long, help_heading = "Plan and workload")]
    pub plan: PathBuf,
    /// The workload the plan was planned from (`asapdb-cli plan --workload`): a
    /// sample of a metric the plan reads whose value
    /// breaks the sign its data workload declares (`column_signs`; a
    /// counter's is non-negative) is refused at ingest, since the plan's
    /// accuracy guarantees rely on it. Refused unless its queries are the
    /// plan's. Without it, no sign is checked.
    #[arg(long, help_heading = "Plan and workload")]
    pub workload: Option<PathBuf>,
    /// Prometheus base URL that answers forwarded queries.
    #[arg(
        long,
        default_value = "http://localhost:9090",
        help_heading = "Query forwarding"
    )]
    pub prometheus_url: String,
    /// Seconds a forwarded query may take before it fails with 502.
    #[arg(long, default_value_t = DEFAULT_FORWARD_TIMEOUT.as_secs(), help_heading = "Query forwarding")]
    pub forward_timeout_seconds: u64,
    /// Address of every HTTP route: Remote Write, VictoriaMetrics import,
    /// OTLP over HTTP, the query APIs, status and `/metrics`.
    #[arg(
        long,
        default_value = "0.0.0.0:8088",
        help_heading = "Listening and protocols"
    )]
    pub listen: String,
    /// Also serve OTLP over gRPC on this address (`0.0.0.0:4317` by
    /// convention), ingested as `/v1/metrics` ingests OTLP over HTTP. Off
    /// by default. Not with `--raw-store-url`: forward mode ingests no OTLP.
    #[arg(
        long,
        conflicts_with = "raw_store_url",
        help_heading = "Listening and protocols"
    )]
    pub otlp_grpc_listen: Option<String>,
    /// A file whose rows are ingested at startup, as Remote Write samples
    /// (ASAPQuery's file ingest sources, with their options below); the
    /// server answers meanwhile. A file that cannot be read to its end
    /// stops the data plane.
    #[command(flatten)]
    pub ingest_file: IngestFileArgs,
    /// How long after the newest sample passes a window's end it is refreshed.
    /// While no sample arrives, event time is taken to advance with the wall
    /// clock: a window closes once no sample has come for its end less the
    /// newest sample time, plus this, plus 1 s.
    #[arg(long, default_value_t = IngestionOptions::default().allowed_lateness_ms, help_heading = "Lateness, watermark and back-pressure")]
    pub allowed_lateness_ms: u64,
    /// Samples further ahead of the wall clock than this are dropped.
    #[arg(long, default_value_t = IngestionOptions::default().max_future_ms, help_heading = "Lateness, watermark and back-pressure")]
    pub max_future_ms: u64,
    /// Where the producers' stream starts (ms since the epoch): every raw
    /// sample at or after it is written to the data plane, so a first window
    /// that starts at or after it is complete and is refreshed. By default
    /// the first window each refresh group sees is skipped. With view
    /// persistence, any start on a view directory that ever held view data
    /// is a restart, whatever the plan or stream start: its first window is
    /// skipped (the samples before the restart are gone), so start a new
    /// stream on an empty directory. With `--no-view-persistence` a restart
    /// cannot be detected: drop this flag when restarting a stream that has
    /// already begun.
    #[arg(long, help_heading = "Lateness, watermark and back-pressure")]
    pub stream_start_ms: Option<i64>,
    /// How much longer than the plan's retention views and raw samples are
    /// kept, so a query this far behind the newest refreshed window is still
    /// answered.
    #[arg(long, default_value_t = IngestionOptions::default().view_retention_margin_ms, help_heading = "Storage and persistence")]
    pub view_retention_margin_ms: u64,
    /// Samples queued for one ingest shard beyond which Remote Write gets
    /// 503.
    #[arg(long, default_value_t = EngineOptions::default().max_queued_samples, help_heading = "Lateness, watermark and back-pressure")]
    pub max_queued_samples: u64,
    /// Refresh windows closed and not yet refreshed beyond which ingestion
    /// waits (and Remote Write then gets 503).
    #[arg(long, default_value_t = EngineOptions::default().max_precompute_backlog, help_heading = "Lateness, watermark and back-pressure")]
    pub max_precompute_backlog: usize,
    /// Ingest shard threads: each routes and appends the samples of the
    /// series hashed to it. Default: a quarter of the cores, at least 1.
    #[arg(long, default_value_t = EngineOptions::default().ingest_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    pub ingest_threads: usize,
    /// How the views of a closed window are built: `push` (each ingest
    /// shard folds its samples into the open windows' pipelines as they
    /// arrive; groups that cannot be built that way, such as wider levels
    /// of a window chain, are built when their window closes) or `window`
    /// (one ingestion run per closed window over buffered raw samples).
    #[arg(long, value_enum, default_value_t = PrecomputeMode::Push, help_heading = "Threads and parallelism")]
    pub precompute_mode: PrecomputeMode,
    /// With `--precompute-mode push`: bytes of open-window state all shards
    /// may hold together.
    #[arg(long, help_heading = "Threads and parallelism")]
    pub precompute_memory_budget_bytes: Option<u64>,
    /// With `--precompute-mode push`: a shard folds its pending samples once
    /// this many are pending (0: fold every request's samples at once).
    #[arg(long, default_value_t = asap_ingest_engine::MorselBatching::default().max_samples, help_heading = "Threads and parallelism")]
    pub push_batch_samples: usize,
    /// With `--precompute-mode push`: a shard also folds its pending samples
    /// once the oldest of them is this old.
    #[arg(long, default_value_t = asap_ingest_engine::MorselBatching::default().max_age_ms, help_heading = "Threads and parallelism")]
    pub push_batch_max_ms: u64,
    /// Threads computing closed refresh windows at once: windows of
    /// different refresh groups, and of one group, run in parallel and are
    /// stored in window order. 1 computes one window at a time. Default: a
    /// quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().precompute_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    pub precompute_threads: usize,
    /// Threads that write the view files (each the files of every n-th
    /// refresh group). Default: a quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().persist_threads, help_heading = "Storage and persistence", hide_default_value = true)]
    pub persist_threads: usize,
    /// Bytes of refreshed windows queued for the persist threads beyond
    /// which further windows are counted; refreshes never wait for the disk.
    #[arg(long, default_value_t = EngineOptions::default().max_persist_backlog_bytes, help_heading = "Storage and persistence")]
    pub max_persist_backlog_bytes: u64,
    /// Never forward a query to Prometheus: refuse a plan with a query the
    /// data plane cannot run, and answer any query the plan does not answer
    /// with an error giving the reason.
    #[arg(long, help_heading = "Query forwarding")]
    pub no_forward: bool,
    /// Forward mode (off by default): deliver every accepted Remote Write
    /// request to this raw store (a VictoriaMetrics single-node base URL),
    /// which also answers every query the plan does not answer and every
    /// other API path, in place of `--prometheus-url`. Cannot be used with
    /// `--no-forward`.
    // `--ingest-file` conflicts with it: the conflict sits here so that
    // `asapdb-cli import` can flatten the file flags without this one.
    #[arg(
        long,
        conflicts_with_all = ["no_forward", "ingest_file"],
        help_heading = "Query forwarding"
    )]
    pub raw_store_url: Option<String>,
    /// The collector-views file `asapdb-cli plan --emit-collector-views` wrote for
    /// the plan: its views are built by the collector,
    /// whose states arrive on `/v1/metrics`, not by this data plane.
    /// Refused when it is of another plan. Saved in `--view-dir`: after a
    /// restart with another plan, a state that a collector which has not
    /// reloaded sends under the previous plan's view key marks the windows
    /// it was for incomplete.
    #[arg(long, help_heading = "Plan and workload")]
    pub collector_views: Option<PathBuf>,
    /// A ClickHouse server's HTTP interface base URL: ClickHouse's query
    /// route, `/clickhouse/query`, forwards every query the plan does not
    /// answer to it; without it they are refused. Cannot be used with
    /// `--no-forward`.
    #[arg(long, conflicts_with = "no_forward", help_heading = "Query forwarding")]
    pub clickhouse_url: Option<String>,
    /// OTLP resource attributes, by their OTLP names, that are labels of
    /// every series of their resource (comma-separated), as Prometheus'
    /// `otlp.promote_resource_attributes`. With `--collector-views`, the
    /// file's `promote_resource_attributes` is used and this flag, if
    /// given, must name the same attributes. Without either, a resource
    /// gives only `job` (from `service.namespace` and `service.name`) and
    /// `instance` (from `service.instance.id`).
    #[arg(long, value_delimiter = ',', help_heading = "Listening and protocols")]
    pub otlp_promote_resource_attributes: Vec<String>,
    /// The database forwarded ClickHouse queries run in.
    #[arg(long, default_value = "default", help_heading = "Query forwarding")]
    pub clickhouse_database: String,
    /// Forward mode: bytes of Remote Write bodies queued or in flight to the
    /// raw store beyond which writes are refused with 503.
    #[arg(long, default_value_t = asap_ingest_engine::RawForwardOptions::new("").max_queued_bytes, help_heading = "Query forwarding")]
    pub raw_forward_queue_bytes: u64,
    /// Forward mode: Remote Write requests delivered to the raw store at once.
    #[arg(long, default_value_t = asap_ingest_engine::RawForwardOptions::new("").concurrency, help_heading = "Query forwarding")]
    pub raw_forward_concurrency: usize,
    /// The most bytes one ingestion or query run may hold.
    #[arg(long, default_value_t = EngineOptions::default().run_memory_limit_bytes, help_heading = "Storage and persistence")]
    pub run_memory_limit_bytes: usize,
    /// Query worker threads, the most queries run at once (default: one per
    /// core). Queries may hold up to this many times the run memory limit.
    #[arg(long, default_value_t = EngineOptions::default().query_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    pub query_threads: usize,
    /// Compute a query-time OneEvaluation node in every query's run instead
    /// of once per evaluation time (for comparison).
    #[arg(long, help_heading = "Threads and parallelism")]
    pub no_shared_results: bool,
    /// Read every series of a raw read's time range, in query and
    /// ingestion runs, whatever the Scan's label predicates select (for
    /// comparison; the answers are the same).
    #[arg(long, help_heading = "Storage and persistence")]
    pub no_label_pushdown: bool,
    /// A JSON file declaring the series key of SQL tables, as
    /// `{"packets": {"series_key": ["src_p16"]}}`: a row's series is named by
    /// these columns only, and its other text columns are stored as fields
    /// of the row, not as one series per label set. For tables whose rows
    /// rarely repeat a label set; the answers are the same. A plan that
    /// reads such a table with PromQL is refused.
    #[arg(long, help_heading = "Storage and persistence")]
    pub table_layouts: Option<PathBuf>,
    /// How long a query-time result is kept behind the watermark.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_retention_ms, help_heading = "Storage and persistence")]
    pub query_time_results_retention_ms: u64,
    /// The most bytes of query-time results kept.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_max_bytes, help_heading = "Storage and persistence")]
    pub query_time_results_max_bytes: usize,
    /// Do not keep final query answers: every request computes every step.
    #[arg(long, help_heading = "Storage and persistence")]
    pub no_result_cache: bool,
    /// The most bytes of final query answers the result cache keeps.
    #[arg(long, default_value_t = EngineOptions::default().result_cache_max_bytes, help_heading = "Storage and persistence")]
    pub result_cache_bytes: usize,
    /// Where the materialized views are persisted (time segments per
    /// refresh group and retention) and read back from: at startup, and for
    /// windows evicted from memory.
    #[arg(
        long,
        default_value = "asap-views",
        help_heading = "Storage and persistence"
    )]
    pub view_dir: PathBuf,
    /// Keep the materialized views in memory only.
    #[arg(long, help_heading = "Storage and persistence")]
    pub no_view_persistence: bool,
    /// How often the view files are synced to disk: a refreshed window is
    /// durable within this long (0: after every window). The default is
    /// VictoriaMetrics' default -inmemoryDataFlushInterval.
    #[arg(long, default_value_t = EngineOptions::default().view_sync_interval_ms, help_heading = "Storage and persistence")]
    pub view_sync_interval_ms: u64,
    /// Bytes of decoded view windows kept in memory; the other windows are
    /// read from the view files (mapped segments, states read in place).
    /// 0: every read is served from the files. Default: from the cgroup's
    /// memory.max, or no limit. Needs view persistence.
    #[arg(long, help_heading = "Storage and persistence")]
    pub view_cache_max_bytes: Option<u64>,
    /// A decoded window not read for this long leaves memory (0: never).
    /// Default: 60 s, or for a view twice the newest interval between
    /// evaluations of the slowest query reading it, when that is longer
    /// and at most 30 min.
    #[arg(long, help_heading = "Storage and persistence")]
    pub view_cache_idle_ms: Option<u64>,
    /// Milliseconds of windows per view file segment; segments past every
    /// view's retention are deleted.
    #[arg(long, default_value_t = EngineOptions::default().view_segment_ms, help_heading = "Storage and persistence")]
    pub view_segment_ms: i64,
    /// How cold view windows are read: `mmap` (sealed segments mapped) or
    /// `pread`.
    #[arg(long, value_enum, default_value_t = ViewReadFlag::Mmap, help_heading = "Storage and persistence")]
    pub view_read: ViewReadFlag,
    /// On SIGTERM or SIGINT, how long the shutdown may take in all: the
    /// refreshed windows still queued are written and synced, then the
    /// servers finish the requests in flight. Past it the data plane exits
    /// anyway, with status 1 if windows were left unwritten.
    #[arg(long, default_value_t = 20, help_heading = "Shutdown")]
    pub shutdown_timeout_seconds: u64,
}

/// ASAPQuery's `ingest: {type: csv}` and `{type: json}` options.
#[derive(clap::Args, Debug, Clone)]
pub struct IngestFileArgs {
    /// The file to ingest at startup. Not with `--raw-store-url`: forward
    /// mode delivers only Remote Write bodies to the raw store.
    #[arg(
        long,
        requires_all = ["ingest_metric_name", "ingest_value_col"],
        help_heading = "File ingest at startup"
    )]
    pub ingest_file: Option<PathBuf>,
    /// Once the file is ingested, raise the event-time barrier to its
    /// newest sample, so every window ending by then is refreshed at once.
    /// Only when the file is the only producer: the barrier makes any
    /// Remote Write or OTLP sample at or before it late.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_file_advance_watermark: bool,
    /// `csv` (a header row naming the columns) or `json` (one JSON object
    /// per line).
    #[arg(long, value_enum, default_value_t = IngestFileFormat::Csv, requires = "ingest_file", help_heading = "File ingest at startup")]
    pub ingest_format: IngestFileFormat,
    /// Every sample's metric name.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_metric_name: Option<String>,
    /// The column holding each row's value.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_value_col: Option<String>,
    /// The columns that are labels (comma-separated).
    #[arg(
        long,
        value_delimiter = ',',
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_label_cols: Vec<String>,
    /// The column holding each row's timestamp: integer milliseconds (CSV),
    /// or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in
    /// `--ingest-timestamp-unit` (JSON; required). A CSV without one gets
    /// `--ingest-start-ts-ms + row * --ingest-ts-step-ms`.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_timestamp_col: Option<String>,
    /// JSON only: `seconds` (the default) or `millis`.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_timestamp_unit: Option<asap_ingest_file::TimestampUnit>,
    /// CSV without a timestamp column: the first row's timestamp (ms).
    #[arg(
        long,
        default_value_t = 0,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_start_ts_ms: i64,
    /// CSV without a timestamp column: milliseconds between rows.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_ts_step_ms: Option<i64>,
    /// Rows handed to the engine at once (0 is 1).
    #[arg(
        long,
        default_value_t = 1000,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    pub ingest_batch_size: usize,
}

/// `--view-read`'s values: the storage engine's `ViewRead`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum ViewReadFlag {
    /// Sealed segments mapped, each fragment decompressed from the
    /// mapping; the active segment read with `pread`.
    Mmap,
    /// Every fragment read with `pread` into a buffer.
    Pread,
}

impl From<ViewReadFlag> for asap_storage_engine::ViewRead {
    fn from(flag: ViewReadFlag) -> Self {
        match flag {
            ViewReadFlag::Mmap => Self::Mmap,
            ViewReadFlag::Pread => Self::Pread,
        }
    }
}

/// `--ingest-format`'s values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum IngestFileFormat {
    Csv,
    Json,
}

impl IngestFileArgs {
    /// The file to ingest, if any; `Err` for options that do not fit.
    pub fn source(self) -> anyhow::Result<Option<asap_ingest_file::FileSource>> {
        let Some(path) = self.ingest_file else {
            return Ok(None);
        };
        if let (IngestFileFormat::Csv, Some(_)) = (self.ingest_format, self.ingest_timestamp_unit) {
            anyhow::bail!("--ingest-timestamp-unit is for --ingest-format json: a CSV timestamp column holds milliseconds");
        }
        let format = match (self.ingest_format, self.ingest_timestamp_col) {
            (IngestFileFormat::Csv, Some(column)) => asap_ingest_file::FileFormat::Csv {
                timestamps: asap_ingest_file::CsvTimestamps::Column(column),
            },
            (IngestFileFormat::Csv, None) => asap_ingest_file::FileFormat::Csv {
                timestamps: asap_ingest_file::CsvTimestamps::Synthesized {
                    start_ms: self.ingest_start_ts_ms,
                    step_ms: self.ingest_ts_step_ms.ok_or_else(|| {
                        anyhow::anyhow!(
                            "--ingest-ts-step-ms is required without --ingest-timestamp-col"
                        )
                    })?,
                },
            },
            (IngestFileFormat::Json, Some(timestamp_col)) => {
                asap_ingest_file::FileFormat::JsonLines {
                    timestamp_col,
                    timestamp_unit: self
                        .ingest_timestamp_unit
                        .unwrap_or(asap_ingest_file::TimestampUnit::Seconds),
                }
            }
            (IngestFileFormat::Json, None) => {
                anyhow::bail!("--ingest-format json requires --ingest-timestamp-col")
            }
        };
        Ok(Some(asap_ingest_file::FileSource {
            path,
            format,
            metric_name: self.ingest_metric_name.unwrap_or_default(),
            value_col: self.ingest_value_col.unwrap_or_default(),
            label_cols: self.ingest_label_cols,
            batch_size: self.ingest_batch_size,
        }))
    }
}
