use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use asap_executor::planner::workload::PlanningWorkload;
use clap::Parser;

/// jemalloc: Remote Write decoding and query runs allocate many small,
/// short-lived objects across threads.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's options, read when it starts (`_RJEM_MALLOC_CONF` in the
/// environment still overrides them): background threads return freed
/// pages within about a second (`dirty_decay_ms`) and skip the muzzy
/// stage, and at most 8 arenas hold them. With the defaults (4 arenas per
/// core, 10 s decay) a data plane answering a dashboard kept 300–450 MiB
/// of freed pages resident at 10k series per metric.
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
static malloc_conf: &[u8] =
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas:8\0";
use asapdb_server::collector_views_file;
use asapdb_server::engine::{EngineOptions, PrecomputeMode};
use asapdb_server::{router, DataPlane, DEFAULT_FORWARD_TIMEOUT};
use ingest_engine::CollectorViewOptions;
use ingest_engine::{IngestionOptions, RawMetrics};

/// Serve Remote Write ingestion and the Prometheus query API for a plan.
#[derive(Parser)]
#[command(name = "asapdb-server")]
struct Args {
    /// The plan file `asapdb-cli --out` wrote.
    #[arg(long, help_heading = "Plan and workload")]
    plan: PathBuf,
    /// The workload the plan was planned from (`asapdb-cli --workload`): a
    /// sample of a metric the plan reads whose value
    /// breaks the sign its data workload declares (`column_signs`; a
    /// counter's is non-negative) is refused at ingest, since the plan's
    /// accuracy guarantees rely on it. Refused unless its queries are the
    /// plan's. Without it, no sign is checked.
    #[arg(long, help_heading = "Plan and workload")]
    workload: Option<PathBuf>,
    /// Prometheus base URL that answers forwarded queries.
    #[arg(
        long,
        default_value = "http://localhost:9090",
        help_heading = "Query forwarding"
    )]
    prometheus_url: String,
    /// Seconds a forwarded query may take before it fails with 502.
    #[arg(long, default_value_t = DEFAULT_FORWARD_TIMEOUT.as_secs(), help_heading = "Query forwarding")]
    forward_timeout_seconds: u64,
    /// Address of every HTTP route: Remote Write, VictoriaMetrics import,
    /// OTLP over HTTP, the query APIs, status and `/metrics`.
    #[arg(
        long,
        default_value = "0.0.0.0:8088",
        help_heading = "Listening and protocols"
    )]
    listen: String,
    /// Also serve OTLP over gRPC on this address (`0.0.0.0:4317` by
    /// convention), ingested as `/v1/metrics` ingests OTLP over HTTP. Off
    /// by default. Not with `--raw-store-url`: forward mode ingests no OTLP.
    #[arg(
        long,
        conflicts_with = "raw_store_url",
        help_heading = "Listening and protocols"
    )]
    otlp_grpc_listen: Option<String>,
    /// A file whose rows are ingested at startup, as Remote Write samples
    /// (ASAPQuery's file ingest sources, with their options below); the
    /// server answers meanwhile. A file that cannot be read to its end
    /// stops the data plane.
    #[command(flatten)]
    ingest_file: IngestFileArgs,
    /// How long after the newest sample passes a window's end it is refreshed.
    /// While no sample arrives, event time is taken to advance with the wall
    /// clock: a window closes once no sample has come for its end less the
    /// newest sample time, plus this, plus 1 s.
    #[arg(long, default_value_t = IngestionOptions::default().allowed_lateness_ms, help_heading = "Lateness, watermark and back-pressure")]
    allowed_lateness_ms: u64,
    /// Samples further ahead of the wall clock than this are dropped.
    #[arg(long, default_value_t = IngestionOptions::default().max_future_ms, help_heading = "Lateness, watermark and back-pressure")]
    max_future_ms: u64,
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
    stream_start_ms: Option<i64>,
    /// How much longer than the plan's retention views and raw samples are
    /// kept, so a query this far behind the newest refreshed window is still
    /// answered.
    #[arg(long, default_value_t = IngestionOptions::default().view_retention_margin_ms, help_heading = "Storage and persistence")]
    view_retention_margin_ms: u64,
    /// Samples queued for one ingest shard beyond which Remote Write gets
    /// 503.
    #[arg(long, default_value_t = EngineOptions::default().max_queued_samples, help_heading = "Lateness, watermark and back-pressure")]
    max_queued_samples: u64,
    /// Refresh windows closed and not yet refreshed beyond which ingestion
    /// waits (and Remote Write then gets 503).
    #[arg(long, default_value_t = EngineOptions::default().max_precompute_backlog, help_heading = "Lateness, watermark and back-pressure")]
    max_precompute_backlog: usize,
    /// Ingest shard threads: each routes and appends the samples of the
    /// series hashed to it. Default: a quarter of the cores, at least 1.
    #[arg(long, default_value_t = EngineOptions::default().ingest_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    ingest_threads: usize,
    /// How the views of a closed window are built: `push` (each ingest
    /// shard folds its samples into the open windows' pipelines as they
    /// arrive; groups that cannot be built that way, such as wider levels
    /// of a window chain, are built when their window closes) or `window`
    /// (one ingestion run per closed window over buffered raw samples).
    #[arg(long, value_enum, default_value_t = PrecomputeMode::Push, help_heading = "Threads and parallelism")]
    precompute_mode: PrecomputeMode,
    /// With `--precompute-mode push`: bytes of open-window state all shards
    /// may hold together.
    #[arg(long, help_heading = "Threads and parallelism")]
    precompute_memory_budget_bytes: Option<u64>,
    /// With `--precompute-mode push`: a shard folds its pending samples once
    /// this many are pending (0: fold every request's samples at once).
    #[arg(long, default_value_t = ingest_engine::MorselBatching::default().max_samples, help_heading = "Threads and parallelism")]
    push_batch_samples: usize,
    /// With `--precompute-mode push`: a shard also folds its pending samples
    /// once the oldest of them is this old.
    #[arg(long, default_value_t = ingest_engine::MorselBatching::default().max_age_ms, help_heading = "Threads and parallelism")]
    push_batch_max_ms: u64,
    /// Threads computing closed refresh windows at once: windows of
    /// different refresh groups, and of one group, run in parallel and are
    /// stored in window order. 1 computes one window at a time. Default: a
    /// quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().precompute_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    precompute_threads: usize,
    /// Threads that write the view files (each the files of every n-th
    /// refresh group). Default: a quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().persist_threads, help_heading = "Storage and persistence", hide_default_value = true)]
    persist_threads: usize,
    /// Bytes of refreshed windows queued for the persist threads beyond
    /// which further windows are counted; refreshes never wait for the disk.
    #[arg(long, default_value_t = EngineOptions::default().max_persist_backlog_bytes, help_heading = "Storage and persistence")]
    max_persist_backlog_bytes: u64,
    /// Never forward a query to Prometheus: refuse a plan with a query the
    /// data plane cannot run, and answer any query the plan does not answer
    /// with an error giving the reason.
    #[arg(long, help_heading = "Query forwarding")]
    no_forward: bool,
    /// Forward mode (off by default): deliver every accepted Remote Write
    /// request to this raw store (a VictoriaMetrics single-node base URL),
    /// which also answers every query the plan does not answer and every
    /// other API path, in place of `--prometheus-url`. Cannot be used with
    /// `--no-forward`.
    #[arg(long, conflicts_with = "no_forward", help_heading = "Query forwarding")]
    raw_store_url: Option<String>,
    /// The collector-views file `asapdb-cli --emit-collector-views` wrote for
    /// the plan: its views are built by the collector,
    /// whose states arrive on `/v1/metrics`, not by this data plane.
    /// Refused when it is of another plan. Saved in `--view-dir`: after a
    /// restart with another plan, a state that a collector which has not
    /// reloaded sends under the previous plan's view key marks the windows
    /// it was for incomplete.
    #[arg(long, help_heading = "Plan and workload")]
    collector_views: Option<PathBuf>,
    /// A ClickHouse server's HTTP interface base URL: ClickHouse's query
    /// route, `/clickhouse/query`, forwards every query the plan does not
    /// answer to it; without it they are refused. Cannot be used with
    /// `--no-forward`.
    #[arg(long, conflicts_with = "no_forward", help_heading = "Query forwarding")]
    clickhouse_url: Option<String>,
    /// OTLP resource attributes, by their OTLP names, that are labels of
    /// every series of their resource (comma-separated), as Prometheus'
    /// `otlp.promote_resource_attributes`. With `--collector-views`, the
    /// file's `promote_resource_attributes` is used and this flag, if
    /// given, must name the same attributes. Without either, a resource
    /// gives only `job` (from `service.namespace` and `service.name`) and
    /// `instance` (from `service.instance.id`).
    #[arg(long, value_delimiter = ',', help_heading = "Listening and protocols")]
    otlp_promote_resource_attributes: Vec<String>,
    /// The database forwarded ClickHouse queries run in.
    #[arg(long, default_value = "default", help_heading = "Query forwarding")]
    clickhouse_database: String,
    /// Forward mode: bytes of Remote Write bodies queued or in flight to the
    /// raw store beyond which writes are refused with 503.
    #[arg(long, default_value_t = ingest_engine::RawForwardOptions::new("").max_queued_bytes, help_heading = "Query forwarding")]
    raw_forward_queue_bytes: u64,
    /// Forward mode: Remote Write requests delivered to the raw store at once.
    #[arg(long, default_value_t = ingest_engine::RawForwardOptions::new("").concurrency, help_heading = "Query forwarding")]
    raw_forward_concurrency: usize,
    /// The most bytes one ingestion or query run may hold.
    #[arg(long, default_value_t = EngineOptions::default().run_memory_limit_bytes, help_heading = "Storage and persistence")]
    run_memory_limit_bytes: usize,
    /// Query worker threads, the most queries run at once (default: one per
    /// core). Queries may hold up to this many times the run memory limit.
    #[arg(long, default_value_t = EngineOptions::default().query_threads, help_heading = "Threads and parallelism", hide_default_value = true)]
    query_threads: usize,
    /// Compute a query-time OneEvaluation node in every query's run instead
    /// of once per evaluation time (for comparison).
    #[arg(long, help_heading = "Threads and parallelism")]
    no_shared_results: bool,
    /// How long a query-time result is kept behind the watermark.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_retention_ms, help_heading = "Storage and persistence")]
    query_time_results_retention_ms: u64,
    /// The most bytes of query-time results kept.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_max_bytes, help_heading = "Storage and persistence")]
    query_time_results_max_bytes: usize,
    /// Do not keep final query answers: every request computes every step.
    #[arg(long, help_heading = "Storage and persistence")]
    no_result_cache: bool,
    /// The most bytes of final query answers the result cache keeps.
    #[arg(long, default_value_t = EngineOptions::default().result_cache_max_bytes, help_heading = "Storage and persistence")]
    result_cache_bytes: usize,
    /// Where the materialized views are persisted (time segments per
    /// refresh group and retention) and read back from: at startup, and for
    /// windows evicted from memory.
    #[arg(
        long,
        default_value = "asap-views",
        help_heading = "Storage and persistence"
    )]
    view_dir: PathBuf,
    /// Keep the materialized views in memory only.
    #[arg(long, help_heading = "Storage and persistence")]
    no_view_persistence: bool,
    /// How often the view files are synced to disk: a refreshed window is
    /// durable within this long (0: after every window). The default is
    /// VictoriaMetrics' default -inmemoryDataFlushInterval.
    #[arg(long, default_value_t = EngineOptions::default().view_sync_interval_ms, help_heading = "Storage and persistence")]
    view_sync_interval_ms: u64,
    /// Bytes of decoded view windows kept in memory; the other windows are
    /// read from the view files (mapped segments, states read in place).
    /// 0: every read is served from the files. Default: from the cgroup's
    /// memory.max, or no limit. Needs view persistence.
    #[arg(long, help_heading = "Storage and persistence")]
    view_cache_max_bytes: Option<u64>,
    /// A decoded window not read for this long leaves memory (0: never).
    /// Default: 60 s, or for a view twice the newest interval between
    /// evaluations of the slowest query reading it, when that is longer
    /// and at most 30 min.
    #[arg(long, help_heading = "Storage and persistence")]
    view_cache_idle_ms: Option<u64>,
    /// Milliseconds of windows per view file segment; segments past every
    /// view's retention are deleted.
    #[arg(long, default_value_t = EngineOptions::default().view_segment_ms, help_heading = "Storage and persistence")]
    view_segment_ms: i64,
    /// How cold view windows are read: `mmap` (sealed segments mapped) or
    /// `pread`.
    #[arg(long, value_enum, default_value_t = ViewReadFlag::Mmap, help_heading = "Storage and persistence")]
    view_read: ViewReadFlag,
    /// On SIGTERM or SIGINT, how long the shutdown may take in all: the
    /// refreshed windows still queued are written and synced, then the
    /// servers finish the requests in flight. Past it the data plane exits
    /// anyway, with status 1 if windows were left unwritten.
    #[arg(long, default_value_t = 20, help_heading = "Shutdown")]
    shutdown_timeout_seconds: u64,
}

/// ASAPQuery's `ingest: {type: csv}` and `{type: json}` options.
#[derive(clap::Args)]
struct IngestFileArgs {
    /// The file to ingest at startup. Not with `--raw-store-url`: forward
    /// mode delivers only Remote Write bodies to the raw store.
    #[arg(
        long,
        requires_all = ["ingest_metric_name", "ingest_value_col"],
        conflicts_with = "raw_store_url", help_heading = "File ingest at startup")]
    ingest_file: Option<PathBuf>,
    /// Once the file is ingested, raise the event-time barrier to its
    /// newest sample, so every window ending by then is refreshed at once.
    /// Only when the file is the only producer: the barrier makes any
    /// Remote Write or OTLP sample at or before it late.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_file_advance_watermark: bool,
    /// `csv` (a header row naming the columns) or `json` (one JSON object
    /// per line).
    #[arg(long, value_enum, default_value_t = IngestFileFormat::Csv, requires = "ingest_file", help_heading = "File ingest at startup")]
    ingest_format: IngestFileFormat,
    /// Every sample's metric name.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_metric_name: Option<String>,
    /// The column holding each row's value.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_value_col: Option<String>,
    /// The columns that are labels (comma-separated).
    #[arg(
        long,
        value_delimiter = ',',
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_label_cols: Vec<String>,
    /// The column holding each row's timestamp: integer milliseconds (CSV),
    /// or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in
    /// `--ingest-timestamp-unit` (JSON; required). A CSV without one gets
    /// `--ingest-start-ts-ms + row * --ingest-ts-step-ms`.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_timestamp_col: Option<String>,
    /// JSON only: `seconds` (the default) or `millis`.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_timestamp_unit: Option<ingest_file::TimestampUnit>,
    /// CSV without a timestamp column: the first row's timestamp (ms).
    #[arg(
        long,
        default_value_t = 0,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_start_ts_ms: i64,
    /// CSV without a timestamp column: milliseconds between rows.
    #[arg(
        long,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_ts_step_ms: Option<i64>,
    /// Rows handed to the engine at once (0 is 1).
    #[arg(
        long,
        default_value_t = 1000,
        requires = "ingest_file",
        help_heading = "File ingest at startup"
    )]
    ingest_batch_size: usize,
}

/// `--view-read`'s values: the storage engine's `ViewRead`.
#[derive(Clone, Copy, clap::ValueEnum)]
enum ViewReadFlag {
    /// Sealed segments mapped, each fragment decompressed from the
    /// mapping; the active segment read with `pread`.
    Mmap,
    /// Every fragment read with `pread` into a buffer.
    Pread,
}

impl From<ViewReadFlag> for storage_engine::ViewRead {
    fn from(flag: ViewReadFlag) -> Self {
        match flag {
            ViewReadFlag::Mmap => Self::Mmap,
            ViewReadFlag::Pread => Self::Pread,
        }
    }
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum IngestFileFormat {
    Csv,
    Json,
}

impl IngestFileArgs {
    /// The file to ingest, if any; `Err` for options that do not fit.
    fn source(self) -> anyhow::Result<Option<ingest_file::FileSource>> {
        let Some(path) = self.ingest_file else {
            return Ok(None);
        };
        if let (IngestFileFormat::Csv, Some(_)) = (self.ingest_format, self.ingest_timestamp_unit) {
            anyhow::bail!("--ingest-timestamp-unit is for --ingest-format json: a CSV timestamp column holds milliseconds");
        }
        let format = match (self.ingest_format, self.ingest_timestamp_col) {
            (IngestFileFormat::Csv, Some(column)) => ingest_file::FileFormat::Csv {
                timestamps: ingest_file::CsvTimestamps::Column(column),
            },
            (IngestFileFormat::Csv, None) => ingest_file::FileFormat::Csv {
                timestamps: ingest_file::CsvTimestamps::Synthesized {
                    start_ms: self.ingest_start_ts_ms,
                    step_ms: self.ingest_ts_step_ms.ok_or_else(|| {
                        anyhow::anyhow!(
                            "--ingest-ts-step-ms is required without --ingest-timestamp-col"
                        )
                    })?,
                },
            },
            (IngestFileFormat::Json, Some(timestamp_col)) => ingest_file::FileFormat::JsonLines {
                timestamp_col,
                timestamp_unit: self
                    .ingest_timestamp_unit
                    .unwrap_or(ingest_file::TimestampUnit::Seconds),
            },
            (IngestFileFormat::Json, None) => {
                anyhow::bail!("--ingest-format json requires --ingest-timestamp-col")
            }
        };
        Ok(Some(ingest_file::FileSource {
            path,
            format,
            metric_name: self.ingest_metric_name.unwrap_or_default(),
            value_col: self.ingest_value_col.unwrap_or_default(),
            label_cols: self.ingest_label_cols,
            batch_size: self.ingest_batch_size,
        }))
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let advance_watermark = args.ingest_file.ingest_file_advance_watermark;
    let file_source = args.ingest_file.source()?;
    let plan = std::fs::read_to_string(&args.plan)?;
    let data_workload = match &args.workload {
        Some(path) => {
            let workload: PlanningWorkload = serde_json::from_str(&std::fs::read_to_string(path)?)
                .with_context(|| format!("parsing {}", path.display()))?;
            let installable =
                asap_executor::planner::plan::installable_plan::InstallablePlan::from_json(&plan)?;
            Some(
                ingest_engine::data_workload_of_plan(&installable, workload)
                    .with_context(|| format!("--workload {}", path.display()))?,
            )
        }
        None => None,
    };
    let (collector, raw_metrics, views_file) = match &args.collector_views {
        Some(path) => {
            let file = collector_views_file::read(path)?;
            (
                CollectorViewOptions::from(&file),
                RawMetrics::of_views_file(&file),
                Some(file),
            )
        }
        None => (
            CollectorViewOptions::default(),
            RawMetrics::AllScanned,
            None,
        ),
    };
    // Without a collector-views file the flag's names are promoted (a
    // raw-only deployment follows Prometheus' `promote_resource_attributes`).
    let mut otlp_label_options =
        ingest_otlp::LabelOptions::from_flag(&args.otlp_promote_resource_attributes);
    if let Some(file) = &views_file {
        otlp_label_options = collector_views_file::otlp_label_options(otlp_label_options, file)
            .map_err(anyhow::Error::msg)?;
    }
    let forward_timeout = Duration::from_secs(args.forward_timeout_seconds);
    let view_dir = (!args.no_view_persistence).then_some(args.view_dir);
    let views_file_dir = view_dir.clone();
    let start = |previous_plan_match_keys| {
        DataPlane::with_options(
            plan,
            args.prometheus_url,
            EngineOptions {
                ingestion: IngestionOptions {
                    allowed_lateness_ms: args.allowed_lateness_ms,
                    max_future_ms: args.max_future_ms,
                    stream_start_ms: args.stream_start_ms,
                    view_retention_margin_ms: args.view_retention_margin_ms,
                    raw_metrics,
                },
                max_queued_samples: args.max_queued_samples,
                max_precompute_backlog: args.max_precompute_backlog,
                ingest_threads: args.ingest_threads,
                precompute_threads: args.precompute_threads,
                persist_threads: args.persist_threads,
                persist_delay_ms: test_persist_delay_ms(),
                max_persist_backlog_bytes: args.max_persist_backlog_bytes,
                no_forward: args.no_forward,
                run_memory_limit_bytes: args.run_memory_limit_bytes,
                query_threads: args.query_threads,
                share_one_evaluation_results: !args.no_shared_results,
                query_time_results_retention_ms: args.query_time_results_retention_ms,
                query_time_results_max_bytes: args.query_time_results_max_bytes,
                result_cache: !args.no_result_cache,
                result_cache_max_bytes: args.result_cache_bytes,
                view_dir,
                view_sync_interval_ms: args.view_sync_interval_ms,
                view_cache_max_bytes: args.view_cache_max_bytes,
                view_cache_idle_ms: args.view_cache_idle_ms,
                view_segment_ms: args.view_segment_ms,
                view_read: args.view_read.into(),
                precompute_mode: args.precompute_mode,
                precompute_memory_budget_bytes: args.precompute_memory_budget_bytes,
                push_batching: ingest_engine::MorselBatching {
                    max_samples: args.push_batch_samples,
                    max_age_ms: args.push_batch_max_ms,
                },
                collector: CollectorViewOptions {
                    previous_plan_match_keys,
                    ..collector
                },
                data_workload,
                ..EngineOptions::default()
            },
        )
    };
    // The saved views file changes only after the plan is installed.
    let state = match (&views_file, &views_file_dir) {
        (Some(file), Some(dir)) => collector_views_file::start_then_save(dir, file, start)?,
        _ => start(Vec::new())?,
    };
    let mut state = state
        .with_forward_timeout(forward_timeout)
        .with_otlp_label_options(otlp_label_options);
    if let Some(url) = &args.clickhouse_url {
        let fallback = query_clickhouse_http::ClickHouseHttpFallback::new(
            url,
            &args.clickhouse_database,
            forward_timeout,
        );
        state = state.with_clickhouse_fallback(fallback)?;
    }
    let state = Arc::new(state);
    let state = match &args.raw_store_url {
        Some(url) => {
            let mut options = ingest_engine::RawForwardOptions::new(url.clone());
            options.max_queued_bytes = args.raw_forward_queue_bytes;
            options.concurrency = args.raw_forward_concurrency;
            let state = Arc::try_unwrap(state)
                .map_err(|_| anyhow::anyhow!("the data plane is already shared"))?
                .with_raw_forward(options)?;
            tracing::info!(raw_store = %url, "forward mode: raw samples and unplanned queries go to the raw store");
            Arc::new(state)
        }
        None => state,
    };
    tracing::info!(queries = state.queries.len(), "installed plan");
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(address = %listener.local_addr()?, "listening");
    let app = router(state.clone());
    // Set once the engine is drained: the servers then finish the requests
    // in flight and stop.
    let (stop_serving, serving_stopped) = tokio::sync::watch::channel(false);
    let stopped = |mut receiver: tokio::sync::watch::Receiver<bool>| async move {
        let _ = receiver.wait_for(|&stop| stop).await;
    };
    let http = axum::serve(listener, app).with_graceful_shutdown(stopped(serving_stopped.clone()));
    let http = async move { anyhow::Ok(http.await?) };
    let grpc_listener = match &args.otlp_grpc_listen {
        Some(address) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            tracing::info!(address = %listener.local_addr()?, "OTLP over gRPC listening");
            Some(listener)
        }
        None => None,
    };
    let grpc = async {
        match grpc_listener {
            Some(listener) => ingest_otlp::serve_grpc(
                state.engine.ingest().clone(),
                state.otlp_limits(),
                state.otlp_label_options.clone(),
                listener,
                stopped(serving_stopped.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error)),
            None => Ok(()),
        }
    };
    let (stop_file, file_stopped) = tokio::sync::watch::channel(false);
    let file = async {
        let Some(source) = file_source else {
            return anyhow::Ok(());
        };
        let path = source.path.clone();
        // A shutdown refuses the file's next rows: stop reading it, not
        // fail.
        tokio::select! {
            biased;
            () = stopped(file_stopped) => {
                tracing::info!(path = %path.display(), "shutdown: file ingest stopped");
            }
            read = ingest_file::ingest_file(state.engine.ingest().clone(), source, advance_watermark) => {
                tracing::info!(path = %path.display(), rows = read?.rows, "file ingested");
            }
        }
        Ok(())
    };
    let serving = async { tokio::try_join!(http, grpc, file).map(|_| ()) };
    tokio::pin!(serving);
    tokio::select! {
        // The servers end only on an error before a shutdown.
        served = &mut serving => return served,
        signal = shutdown_signal() => signal?,
    }

    // One deadline for the whole shutdown, so neither a slow disk nor a
    // request that does not finish holds the process.
    let timeout = Duration::from_secs(args.shutdown_timeout_seconds);
    let deadline = tokio::time::Instant::now() + timeout;
    let _ = stop_file.send(true);
    state.engine.stop();
    tracing::info!(
        persist_backlog_windows = state.engine.persist_backlog_windows(),
        "shutdown: writes refused (503); waiting for the refreshed windows to be written"
    );
    let engine = state.clone();
    let mut drained = tokio::task::spawn_blocking(move || engine.engine.wait_stopped(timeout));
    // The servers keep answering queries while the engine drains.
    let all_written = tokio::select! {
        drained = &mut drained => drained?,
        served = &mut serving => {
            served?;
            drained.await?
        }
    };
    if all_written {
        tracing::info!("shutdown: every refreshed window is written and synced");
    } else {
        tracing::error!(
            persist_backlog_windows = state.engine.persist_backlog_windows(),
            timeout_seconds = args.shutdown_timeout_seconds,
            "shutdown: the refreshed windows were not all written and synced; the ones left are lost"
        );
    }
    let _ = stop_serving.send(true);
    match tokio::time::timeout_at(deadline, &mut serving).await {
        Ok(served) => {
            served?;
            tracing::info!("shutdown: servers stopped");
        }
        Err(_) => tracing::warn!(
            timeout_seconds = args.shutdown_timeout_seconds,
            "shutdown: requests still in flight at the deadline are dropped"
        ),
    }
    anyhow::ensure!(all_written, "refreshed windows were lost at shutdown");
    Ok(())
}

/// For tests: how long each persist thread waits before writing each
/// window, as a slow disk would (`ASAP_TEST_PERSIST_DELAY_MS`).
#[cfg(feature = "test-support")]
fn test_persist_delay_ms() -> u64 {
    std::env::var("ASAP_TEST_PERSIST_DELAY_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(0)
}

#[cfg(not(feature = "test-support"))]
fn test_persist_delay_ms() -> u64 {
    0
}

/// Waits for SIGTERM or SIGINT.
async fn shutdown_signal() -> anyhow::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let name = tokio::select! {
        _ = terminate.recv() => "SIGTERM",
        _ = interrupt.recv() => "SIGINT",
    };
    tracing::info!(signal = name, "shutdown: signal received");
    Ok(())
}

#[cfg(test)]
mod cli_docs;

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::Args;

    /// docs/cli-reference/index.md's option tables for `asapdb-server` are the ones
    /// clap's definition renders (`UPDATE_CLI_REFERENCE=1` rewrites them).
    #[test]
    fn cli_reference_matches_clap() {
        if let Err(problem) = crate::cli_docs::check_or_update(&Args::command()) {
            panic!("{problem}");
        }
    }
}
