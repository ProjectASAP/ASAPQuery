//! The data plane's own measurements, for profiling and benchmarks: thread
//! CPU time and wall time of each phase (Remote Write and OTLP decode, append,
//! precompute per refresh group, query run per query text), query latency,
//! the watermark, bytes held, and each thread's CPU time by name, rendered
//! with the stores' and the engines' gauges in the Prometheus text format
//! for `GET /metrics` ([`render_metrics`]); and what limits a repeated log
//! message ([`LogLimiter`], [`OutageLog`]).

#![warn(unreachable_pub)]

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

mod log_limiter;
mod prometheus_text;

pub use log_limiter::{LogLimiter, OutageLog};
pub use prometheus_text::{
    render_metrics, Gauges, IngestionCounts, QueryTimeResultCounts, ResultCacheCounts,
    ViewTierGauges,
};

/// CPU time this thread has used, in nanoseconds.
pub fn thread_cpu_ns() -> u64 {
    cpu_clock_ns(libc::CLOCK_THREAD_CPUTIME_ID)
}

/// CPU time of the whole process, in seconds, with the threads that have ended.
fn process_cpu_seconds() -> f64 {
    cpu_clock_ns(libc::CLOCK_PROCESS_CPUTIME_ID) as f64 / 1e9
}

/// The time of a CPU clock, in nanoseconds; 0 if it cannot be read.
fn cpu_clock_ns(clock: libc::clockid_t) -> u64 {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a valid timespec to write.
    let status = unsafe { libc::clock_gettime(clock, &mut time) };
    if status != 0 {
        return 0;
    }
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

/// The start of one measured phase on the current thread.
pub struct Timer {
    cpu_ns: u64,
    wall: Instant,
}

impl Timer {
    pub fn start() -> Self {
        Self {
            cpu_ns: thread_cpu_ns(),
            wall: Instant::now(),
        }
    }
}

/// How often a phase ran and the thread CPU and wall time it took.
#[derive(Default)]
pub struct PhaseStats {
    runs: AtomicU64,
    cpu_ns: AtomicU64,
    wall_ns: AtomicU64,
}

impl PhaseStats {
    /// Records one run started at `timer`, ending now on the same thread;
    /// returns its wall time in seconds.
    pub fn record(&self, timer: Timer) -> f64 {
        let wall = timer.wall.elapsed();
        self.runs.fetch_add(1, Ordering::Relaxed);
        self.cpu_ns.fetch_add(
            thread_cpu_ns().saturating_sub(timer.cpu_ns),
            Ordering::Relaxed,
        );
        self.wall_ns
            .fetch_add(wall.as_nanos() as u64, Ordering::Relaxed);
        wall.as_secs_f64()
    }

    /// Its runs, CPU and wall time in the Prometheus text format.
    pub fn render(&self, out: &mut String, labels: &str) {
        let seconds = |ns: &AtomicU64| ns.load(Ordering::Relaxed) as f64 / 1e9;
        let _ = writeln!(
            out,
            "asap_phase_runs_total{{{labels}}} {}",
            self.runs.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "asap_phase_cpu_seconds_total{{{labels}}} {}",
            seconds(&self.cpu_ns)
        );
        let _ = writeln!(
            out,
            "asap_phase_wall_seconds_total{{{labels}}} {}",
            seconds(&self.wall_ns)
        );
    }
}

/// Upper bounds of the query latency histogram's buckets, in seconds.
const LATENCY_BUCKETS_S: [f64; 10] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0, 5.0];

/// A histogram of query latencies.
#[derive(Default)]
pub struct Latency {
    /// Observations at or below each bucket's bound (not cumulative).
    buckets: [AtomicU64; LATENCY_BUCKETS_S.len()],
    count: AtomicU64,
    sum_ns: AtomicU64,
}

impl Latency {
    pub fn observe(&self, seconds: f64) {
        if let Some(bucket) = LATENCY_BUCKETS_S.iter().position(|b| seconds <= *b) {
            self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_ns
            .fetch_add((seconds * 1e9) as u64, Ordering::Relaxed);
    }

    /// The histogram `name` in the Prometheus text format.
    pub fn render(&self, out: &mut String, name: &str, labels: &str) {
        let mut cumulative = 0;
        for (bound, bucket) in LATENCY_BUCKETS_S.iter().zip(&self.buckets) {
            cumulative += bucket.load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{bound}\"}} {cumulative}");
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {count}");
        let _ = writeln!(
            out,
            "{name}_sum{{{labels}}} {}",
            self.sum_ns.load(Ordering::Relaxed) as f64 / 1e9
        );
        let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
    }
}

/// One refresh group's windows on their way through the precompute task
/// pool.
#[derive(Default)]
pub struct WindowLatency {
    /// Windows committed (refreshed, already stored or failed).
    pub windows: AtomicU64,
    /// From the window closing to its computation starting: the backlog,
    /// waiting for the windows it reads and for a free worker.
    pub queue_wait_ns: AtomicU64,
    /// From its computation ending to its commit: waiting for the group's
    /// earlier windows.
    pub commit_wait_ns: AtomicU64,
    /// From the window's end (event time) to its commit (wall clock).
    pub ready_ms: AtomicU64,
    pub ready_max_ms: AtomicU64,
    /// The runs a window is split into, by series (1: one run).
    pub parts: AtomicU64,
}

impl WindowLatency {
    pub fn record(
        &self,
        queue_wait: std::time::Duration,
        commit_wait: std::time::Duration,
        ready_ms: i64,
    ) {
        self.windows.fetch_add(1, Ordering::Relaxed);
        self.queue_wait_ns
            .fetch_add(queue_wait.as_nanos() as u64, Ordering::Relaxed);
        self.commit_wait_ns
            .fetch_add(commit_wait.as_nanos() as u64, Ordering::Relaxed);
        self.ready_ms.fetch_add(ready_ms as u64, Ordering::Relaxed);
        self.ready_max_ms
            .fetch_max(ready_ms as u64, Ordering::Relaxed);
    }
}

/// Rows of some runs' raw reads since the plan was installed (a new
/// install starts from zero): how many were in the reads' time ranges, and
/// how many the reads returned after the store kept only the series the
/// `Scan`'s label predicates select.
#[derive(Debug, Default)]
pub struct RawReadCounts {
    pub reads: AtomicU64,
    /// Rows in the reads' time ranges; for an ingestion run split by
    /// series, of its part of the series only.
    pub rows_in_time_range: AtomicU64,
    pub rows_returned: AtomicU64,
}

/// One planned query's measurements.
#[derive(Default)]
pub struct QueryMetrics {
    /// The query run of an instant query, on its worker thread.
    pub run: PhaseStats,
    /// From an instant request reaching the engine to its answer, queueing
    /// for a worker included.
    pub latency: Latency,
    /// The query run of one step of a range query.
    pub range_step_run: PhaseStats,
    /// From a range request reaching the data plane to its answer.
    pub range_latency: Latency,
    /// Steps of the range requests answered.
    pub range_steps: AtomicU64,
    /// Of those, the steps the result cache answered.
    pub range_steps_cached: AtomicU64,
}

/// Push precompute's measurements, by refresh group and ingest shard.
pub struct PushMetrics {
    /// Folding one morsel into a group's open windows on a shard.
    pub push: Vec<Vec<PhaseStats>>,
    /// Sealing a window of a group on a shard.
    pub seal: Vec<Vec<PhaseStats>>,
    /// Combining a window's partials, by group.
    pub combine: Vec<PhaseStats>,
    /// Committing pushed windows.
    pub commit: PhaseStats,
    /// Bytes of open-window state, by group and shard.
    pub state_bytes: Vec<Vec<AtomicU64>>,
    /// Open instances by shard.
    pub open_instances: Vec<AtomicU64>,
    /// By shard: some group has more than one window open there.
    pub older_window_open: Vec<AtomicBool>,
    /// From the newest committed window's end to its commit.
    pub commit_lag_ms: AtomicI64,
}

impl PushMetrics {
    pub fn new(groups: usize, shards: usize) -> Self {
        let grid = || {
            (0..groups)
                .map(|_| (0..shards).map(|_| PhaseStats::default()).collect())
                .collect()
        };
        Self {
            push: grid(),
            seal: grid(),
            combine: (0..groups).map(|_| PhaseStats::default()).collect(),
            commit: PhaseStats::default(),
            state_bytes: (0..groups)
                .map(|_| (0..shards).map(|_| AtomicU64::new(0)).collect())
                .collect(),
            open_instances: (0..shards).map(|_| AtomicU64::new(0)).collect(),
            older_window_open: (0..shards).map(|_| AtomicBool::new(false)).collect(),
            commit_lag_ms: AtomicI64::new(0),
        }
    }

    /// Open-window state over every group and shard.
    pub fn total_state_bytes(&self) -> u64 {
        self.state_bytes
            .iter()
            .flatten()
            .map(|b| b.load(Ordering::Relaxed))
            .sum()
    }

    /// Its phases in the Prometheus text format.
    pub fn render(&self, out: &mut String) {
        for (group, shards) in self.push.iter().enumerate() {
            for (shard, stats) in shards.iter().enumerate() {
                stats.render(
                    out,
                    &format!("phase=\"precompute_push\",group=\"{group}\",shard=\"{shard}\""),
                );
            }
        }
        for (group, shards) in self.seal.iter().enumerate() {
            for (shard, stats) in shards.iter().enumerate() {
                stats.render(
                    out,
                    &format!("phase=\"precompute_seal\",group=\"{group}\",shard=\"{shard}\""),
                );
            }
        }
        for (group, stats) in self.combine.iter().enumerate() {
            stats.render(
                out,
                &format!("phase=\"precompute_combine\",group=\"{group}\""),
            );
        }
        self.commit.render(out, "phase=\"precompute_commit\"");
    }

    /// Its gauges in the Prometheus text format.
    pub fn render_gauges(&self, out: &mut String) {
        let _ = writeln!(out, "# HELP asap_precompute_state_bytes Bytes of open push-window state.\n# TYPE asap_precompute_state_bytes gauge");
        for (group, shards) in self.state_bytes.iter().enumerate() {
            for (shard, bytes) in shards.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "asap_precompute_state_bytes{{group=\"{group}\",shard=\"{shard}\"}} {}",
                    bytes.load(Ordering::Relaxed)
                );
            }
        }
        let _ = writeln!(out, "# HELP asap_precompute_open_instances Open push windows per shard.\n# TYPE asap_precompute_open_instances gauge");
        for (shard, open) in self.open_instances.iter().enumerate() {
            let _ = writeln!(
                out,
                "asap_precompute_open_instances{{shard=\"{shard}\"}} {}",
                open.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# HELP asap_window_commit_lag_seconds From the newest committed window's end to its commit.\n# TYPE asap_window_commit_lag_seconds gauge\nasap_window_commit_lag_seconds {}",
            self.commit_lag_ms.load(Ordering::Relaxed) as f64 / 1e3
        );
    }
}

/// Upper bounds of the collector state arrival delay histogram's buckets,
/// in seconds: states usually come within a second of their window's
/// end; later ones merge into a committed window.
const ARRIVAL_DELAY_BUCKETS_S: [f64; 9] = [0.5, 1.0, 2.0, 4.0, 6.0, 8.0, 12.0, 30.0, 60.0];

/// One collector view's states and windows.
#[derive(Default)]
struct CollectorViewCounts {
    /// States by outcome: `staged`, `duplicate`, `merged`, `merged_late`,
    /// `dropped_late`, `held`, `incomplete`, `expired`.
    outcomes: BTreeMap<&'static str, u64>,
    /// States rejected, by reason.
    rejected: BTreeMap<&'static str, u64>,
    /// Windows by outcome: `committed`, `empty` (no state at commit).
    windows: BTreeMap<&'static str, u64>,
    /// From each decoded state's window end to its arrival, not cumulative
    /// per bucket; the last bucket is beyond every bound.
    delay_buckets: [u64; ARRIVAL_DELAY_BUCKETS_S.len() + 1],
    delay_sum_ms: u64,
}

/// What happened to collector view states, per view (by node id; `None`:
/// a view the installed plan has not, counted as `node_id="unknown"`);
/// rendered only once a state has arrived.
#[derive(Default)]
pub struct CollectorStateMetrics {
    views: Mutex<BTreeMap<Option<usize>, CollectorViewCounts>>,
}

impl CollectorStateMetrics {
    fn with(&self, view: Option<usize>, update: impl FnOnce(&mut CollectorViewCounts)) {
        let mut views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        update(views.entry(view).or_default());
    }

    /// `count` states of `view` with `outcome`.
    pub fn outcome(&self, view: usize, outcome: &'static str, count: u64) {
        self.with(Some(view), |v| {
            *v.outcomes.entry(outcome).or_default() += count
        });
    }

    /// `count` states of `view` rejected for `reason`.
    pub fn rejected(&self, view: Option<usize>, reason: &'static str, count: u64) {
        self.with(view, |v| *v.rejected.entry(reason).or_default() += count);
    }

    /// A window of `view` with `outcome`.
    pub fn window(&self, view: usize, outcome: &'static str) {
        self.with(Some(view), |v| *v.windows.entry(outcome).or_default() += 1);
    }

    /// A state of `view` arrived `delay_ms` after its window's end.
    pub fn arrived(&self, view: usize, delay_ms: i64) {
        let seconds = delay_ms as f64 / 1e3;
        let bucket = ARRIVAL_DELAY_BUCKETS_S
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(ARRIVAL_DELAY_BUCKETS_S.len());
        self.with(Some(view), |v| {
            v.delay_buckets[bucket] += 1;
            v.delay_sum_ms += delay_ms.max(0) as u64;
        });
    }

    /// The count of states with `outcome`, over every view.
    #[cfg(feature = "test-support")]
    pub fn outcome_total(&self, outcome: &str) -> u64 {
        let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        views
            .values()
            .filter_map(|counts| counts.outcomes.get(outcome))
            .sum()
    }

    /// The `asap_collector_states_*` and `asap_collector_view_windows_total`
    /// series in the Prometheus text format;
    /// nothing before a state arrived.
    pub fn render(&self, out: &mut String) {
        let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        if views.is_empty() {
            return;
        }
        let views: Vec<(String, &CollectorViewCounts)> = views
            .iter()
            .map(|(view, counts)| (view.map_or("unknown".into(), |id| id.to_string()), counts))
            .collect();
        let _ = writeln!(out, "# HELP asap_collector_states_total Collector view states by outcome: staged, duplicate (its (instance id, sequence) already applied or held), merged (into the one staged), merged_late (into their closed window), dropped_late (their window past retention), held (waiting for its base), incomplete (base never came, or window incomplete), expired (staged for a window skipped as past retention).\n# TYPE asap_collector_states_total counter");
        for (node_id, counts) in &views {
            for (outcome, count) in &counts.outcomes {
                let _ = writeln!(
                    out,
                    "asap_collector_states_total{{node_id=\"{node_id}\",outcome=\"{outcome}\"}} {count}"
                );
            }
        }
        let _ = writeln!(out, "# HELP asap_collector_states_rejected_total Collector view states rejected, by reason.\n# TYPE asap_collector_states_rejected_total counter");
        for (node_id, counts) in &views {
            for (reason, count) in &counts.rejected {
                let _ = writeln!(out, "asap_collector_states_rejected_total{{node_id=\"{node_id}\",reason=\"{reason}\"}} {count}");
            }
        }
        let _ = writeln!(out, "# HELP asap_collector_view_windows_total Collector view windows at commit: committed, or empty (no state; stored empty).\n# TYPE asap_collector_view_windows_total counter");
        for (node_id, counts) in &views {
            for (outcome, count) in &counts.windows {
                let _ = writeln!(out, "asap_collector_view_windows_total{{node_id=\"{node_id}\",outcome=\"{outcome}\"}} {count}");
            }
        }
        let name = "asap_collector_states_arrival_delay_seconds";
        let _ = writeln!(out, "# HELP {name} From a collector state's window end to its arrival.\n# TYPE {name} histogram");
        for (node_id, counts) in &views {
            let mut cumulative = 0;
            for (bound, bucket) in ARRIVAL_DELAY_BUCKETS_S.iter().zip(&counts.delay_buckets) {
                cumulative += bucket;
                let _ = writeln!(
                    out,
                    "{name}_bucket{{node_id=\"{node_id}\",le=\"{bound}\"}} {cumulative}"
                );
            }
            let count: u64 = counts.delay_buckets.iter().sum();
            let _ = writeln!(
                out,
                "{name}_bucket{{node_id=\"{node_id}\",le=\"+Inf\"}} {count}"
            );
            let _ = writeln!(
                out,
                "{name}_sum{{node_id=\"{node_id}\"}} {}",
                counts.delay_sum_ms as f64 / 1e3
            );
            let _ = writeln!(out, "{name}_count{{node_id=\"{node_id}\"}} {count}");
        }
    }
}

/// Every measurement the engine's threads record.
pub struct Metrics {
    /// Push precompute's measurements (push mode only).
    pub push: Option<PushMetrics>,
    /// Remote Write decode and series interning, on the HTTP threads.
    pub remote_write_decode: PhaseStats,
    /// OTLP decode and series interning, on the HTTP threads.
    pub otlp_decode: PhaseStats,
    /// OTLP data points rejected: points of sums with DELTA temporality.
    pub otlp_rejected_points: AtomicU64,
    /// Samples refused at ingest for breaking the sign the data workload
    /// declares for their metric.
    pub samples_rejected_sign: AtomicU64,
    /// Samples ingested though they break the Planner's default sign for
    /// their metric (a histogram or summary `_sum` read as a counter).
    pub samples_sign_unverified: AtomicU64,
    /// Storing one ingest command's samples on the ingest thread: routing,
    /// appending, closing windows, compacting and evicting panes.
    pub append: PhaseStats,
    /// Each refresh group's ingestion runs, with its labels.
    pub precompute: Vec<(String, PhaseStats)>,
    /// Each refresh group's waits around its ingestion runs.
    pub precompute_windows: Vec<WindowLatency>,
    /// Wall time the precompute threads spent computing windows.
    pub precompute_busy_ns: AtomicU64,
    /// Threads computing windows (`threads.precompute`).
    pub precompute_threads: AtomicU64,
    /// The watermark, `i64::MIN` before the first.
    pub watermark_ms: AtomicI64,
    pub raw_data_bytes: AtomicU64,
    pub raw_data_samples: AtomicU64,
    pub raw_data_panes: AtomicU64,
    /// Bytes written to the view files.
    pub view_persisted_bytes: AtomicU64,
    /// Time spent syncing the view files.
    pub view_sync_ns: AtomicU64,
    /// View windows not written to the files (a sketch state, or an error).
    pub view_windows_not_persisted: AtomicU64,
    /// View windows loaded from the files at startup.
    pub view_windows_loaded: AtomicU64,
    /// View files set aside at startup (another plan, group, file format
    /// or state format): their windows are not loaded.
    pub view_files_set_aside: AtomicU64,
    /// Time the precompute thread waited for room in the persist backlog.
    pub view_persist_over_bound: AtomicU64,
    /// Bytes of the view files (segments) held.
    pub view_file_bytes: AtomicU64,
    /// View segments whose pages were advised cold.
    pub view_segments_marked_cold: AtomicU64,
    /// Collector view states, per view.
    pub collector_states: CollectorStateMetrics,
    /// Rows of the ingestion runs' raw reads.
    pub ingestion_raw_reads: Arc<RawReadCounts>,
}

impl Metrics {
    /// Measurements for refresh groups described by `groups` (window width
    /// and view ids). The planned queries' measurements are the query
    /// engine's ([`QueryMetrics`]).
    pub fn new(groups: &[(i64, Vec<String>)]) -> Self {
        Self {
            push: None,
            remote_write_decode: PhaseStats::default(),
            otlp_decode: PhaseStats::default(),
            otlp_rejected_points: AtomicU64::new(0),
            samples_rejected_sign: AtomicU64::new(0),
            samples_sign_unverified: AtomicU64::new(0),
            append: PhaseStats::default(),
            precompute: groups
                .iter()
                .enumerate()
                .map(|(index, (width_ms, views))| {
                    let labels = format!(
                        "phase=\"precompute\",group=\"{index}\",window_ms=\"{width_ms}\",views=\"{}\"",
                        views.join(",")
                    );
                    (labels, PhaseStats::default())
                })
                .collect(),
            precompute_windows: groups.iter().map(|_| WindowLatency::default()).collect(),
            precompute_busy_ns: AtomicU64::new(0),
            precompute_threads: AtomicU64::new(1),
            watermark_ms: AtomicI64::new(i64::MIN),
            raw_data_bytes: AtomicU64::new(0),
            raw_data_samples: AtomicU64::new(0),
            raw_data_panes: AtomicU64::new(0),
            view_persisted_bytes: AtomicU64::new(0),
            view_sync_ns: AtomicU64::new(0),
            view_windows_not_persisted: AtomicU64::new(0),
            view_windows_loaded: AtomicU64::new(0),
            view_files_set_aside: AtomicU64::new(0),
            view_persist_over_bound: AtomicU64::new(0),
            view_file_bytes: AtomicU64::new(0),
            view_segments_marked_cold: AtomicU64::new(0),
            collector_states: CollectorStateMetrics::default(),
            ingestion_raw_reads: Arc::default(),
        }
    }
}

/// The process's resident set size, from `/proc/self/statm`.
pub fn resident_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split(' ').nth(1)?.parse().ok()?;
    // SAFETY: sysconf has no preconditions.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(pages * u64::try_from(page_size).ok()?)
}

/// CPU seconds of each live thread, summed by name with trailing digits
/// removed (`query-0`, `query-1`, … are `query-`).
pub fn thread_cpu_seconds() -> BTreeMap<String, f64> {
    // SAFETY: sysconf has no preconditions.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let mut by_name = BTreeMap::new();
    for task in std::fs::read_dir("/proc/self/task").into_iter().flatten() {
        let Ok(task) = task else { continue };
        let path = task.path();
        let (Ok(comm), Ok(stat)) = (
            std::fs::read_to_string(path.join("comm")),
            std::fs::read_to_string(path.join("stat")),
        ) else {
            continue;
        };
        // After the parenthesized name: utime and stime are fields 14 and 15.
        let Some(fields) = stat.rfind(')').map(|end| &stat[end + 2..]) else {
            continue;
        };
        let fields: Vec<&str> = fields.split(' ').collect();
        let (Some(Ok(user)), Some(Ok(system))) = (
            fields.get(11).map(|f| f.parse::<f64>()),
            fields.get(12).map(|f| f.parse::<f64>()),
        ) else {
            continue;
        };
        let name = comm.trim().trim_end_matches(|c: char| c.is_ascii_digit());
        *by_name.entry(name.to_string()).or_insert(0.0) += (user + system) / ticks;
    }
    by_name
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A phase records the thread CPU it burns.
    #[test]
    fn a_phase_records_its_thread_cpu() {
        let stats = PhaseStats::default();
        let timer = Timer::start();
        let mut x = 0u64;
        for i in 0..5_000_000u64 {
            x = x.wrapping_add(i * i);
        }
        std::hint::black_box(x);
        stats.record(timer);
        assert!(stats.cpu_ns.load(Ordering::Relaxed) > 0);
    }

    /// The CPU time of the process keeps the time of a thread that has ended.
    #[test]
    fn process_cpu_includes_ended_threads() {
        let before = process_cpu_seconds();
        let used_ns = std::thread::spawn(|| {
            while thread_cpu_ns() < 20_000_000 {
                std::hint::spin_loop();
            }
            thread_cpu_ns()
        })
        .join()
        .unwrap();
        assert!(process_cpu_seconds() - before >= used_ns as f64 / 1e9);
    }
}
