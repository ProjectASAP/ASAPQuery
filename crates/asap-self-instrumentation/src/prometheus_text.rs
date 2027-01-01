//! The data plane's measurements and the gauges it reads from the engines
//! and stores, in the Prometheus text format (`GET /metrics`).

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{thread_cpu_seconds, Metrics, PhaseStats, QueryMetrics, RawReadCounts, WindowLatency};

/// What `/metrics` reports beside [`Metrics`], read by the caller from the
/// engines and stores.
pub struct Gauges<'a> {
    pub ingestion: IngestionCounts,
    pub samples_queued: u64,
    pub precompute_backlog: u64,
    pub persist_backlog: u64,
    pub persist_backlog_bytes: u64,
    /// Bytes of the materialized view rows held.
    pub view_bytes: u64,
    pub now_ms: i64,
    /// Each planned query's measurements, by query text, sorted.
    pub queries: &'a [(String, QueryMetrics)],
    /// Rows of the query runs' raw reads.
    pub query_raw_reads: &'a RawReadCounts,
    pub query_time_results: QueryTimeResultCounts,
    /// `None` when the result cache is off.
    pub result_cache: Option<ResultCacheCounts>,
    /// The views' cold tier, when they are persisted.
    pub view_tier: Option<ViewTierGauges<'a>>,
}

/// Ingestion's sample and window counters.
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestionCounts {
    pub samples_accepted: u64,
    pub samples_dropped_late: u64,
    pub samples_duplicate: u64,
    pub samples_dropped_future: u64,
    pub samples_unrouted: u64,
    pub samples_merged_late: u64,
    pub windows_refreshed: u64,
    pub windows_failed: u64,
    pub windows_skipped_first: u64,
    pub windows_skipped_expired: u64,
    pub windows_already_stored: u64,
    pub windows_closed_by_wall_clock: u64,
}

/// The query-time `OneEvaluation` results held.
#[derive(Debug, Clone, Copy, Default)]
pub struct QueryTimeResultCounts {
    pub bytes: u64,
    /// Results held, computed or being computed.
    pub results: u64,
    pub computes: u64,
    pub hits: u64,
}

/// The result cache's size and lookups.
#[derive(Debug, Clone, Copy, Default)]
pub struct ResultCacheCounts {
    pub bytes: u64,
    pub entries: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

/// The views' cold tier: its decode phase, its window cache and its reads.
pub struct ViewTierGauges<'a> {
    pub decode: &'a PhaseStats,
    pub cache_bytes: u64,
    pub cache_entries: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub pending_bytes: u64,
    pub pinned_bytes: u64,
    pub cold_reads: u64,
    pub cold_read_bytes: u64,
}

/// `metrics` and `gauges` in the Prometheus text format.
pub fn render_metrics(metrics: &Metrics, gauges: &Gauges) -> String {
    let mut out = String::new();
    let family = |out: &mut String, name: &str, kind: &str, help: &str| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    };

    family(
        &mut out,
        "asap_phase_runs_total",
        "counter",
        "Runs of each measured phase.",
    );
    family(
        &mut out,
        "asap_phase_cpu_seconds_total",
        "counter",
        "Thread CPU time of each measured phase.",
    );
    family(
        &mut out,
        "asap_phase_wall_seconds_total",
        "counter",
        "Wall time of each measured phase.",
    );
    metrics
        .remote_write_decode
        .render(&mut out, "phase=\"remote_write_decode\"");
    metrics
        .otlp_decode
        .render(&mut out, "phase=\"otlp_decode\"");
    metrics.append.render(&mut out, "phase=\"append\"");
    if let Some(tier) = &gauges.view_tier {
        tier.decode.render(&mut out, "phase=\"view_decode\"");
    }
    for (labels, stats) in &metrics.precompute {
        stats.render(&mut out, labels);
    }
    if let Some(push) = &metrics.push {
        push.render(&mut out);
    }
    for (query, query_metrics) in gauges.queries {
        let labels = format!("phase=\"query\",query=\"{}\"", escape(query));
        query_metrics.run.render(&mut out, &labels);
        let labels = format!("phase=\"query_range_step\",query=\"{}\"", escape(query));
        query_metrics.range_step_run.render(&mut out, &labels);
    }

    family(
        &mut out,
        "asap_query_latency_seconds",
        "histogram",
        "Planned instant query latency in the engine, queueing for a worker included.",
    );
    for (query, query_metrics) in gauges.queries {
        let labels = format!("query=\"{}\"", escape(query));
        query_metrics
            .latency
            .render(&mut out, "asap_query_latency_seconds", &labels);
    }
    family(
        &mut out,
        "asap_range_query_latency_seconds",
        "histogram",
        "Planned range query latency, every step included.",
    );
    for (query, query_metrics) in gauges.queries {
        let labels = format!("query=\"{}\"", escape(query));
        query_metrics
            .range_latency
            .render(&mut out, "asap_range_query_latency_seconds", &labels);
    }
    for (name, help, count) in [
        (
            "asap_range_query_steps_total",
            "Steps of the planned range requests answered.",
            (|m: &QueryMetrics| &m.range_steps) as fn(&QueryMetrics) -> &AtomicU64,
        ),
        (
            "asap_range_query_steps_cached_total",
            "Steps of the planned range requests the result cache answered.",
            |m: &QueryMetrics| &m.range_steps_cached,
        ),
    ] {
        family(&mut out, name, "counter", help);
        for (query, query_metrics) in gauges.queries {
            let _ = writeln!(
                out,
                "{name}{{query=\"{}\"}} {}",
                escape(query),
                count(query_metrics).load(Ordering::Relaxed)
            );
        }
    }

    family(
        &mut out,
        "asap_samples_total",
        "counter",
        "Samples by what ingestion did with them; rejected_sign: refused at ingest for breaking the sign the data workload declares for their metric; sign_unverified: ingested though they break the Planner's default sign for their metric (a histogram or summary _sum).",
    );
    let stats = gauges.ingestion;
    for (outcome, count) in [
        ("accepted", stats.samples_accepted),
        ("dropped_late", stats.samples_dropped_late),
        ("dropped_duplicate", stats.samples_duplicate),
        ("dropped_future", stats.samples_dropped_future),
        ("unrouted", stats.samples_unrouted),
        ("merged_late", stats.samples_merged_late),
        (
            "rejected_sign",
            metrics.samples_rejected_sign.load(Ordering::Relaxed),
        ),
        (
            "sign_unverified",
            metrics.samples_sign_unverified.load(Ordering::Relaxed),
        ),
    ] {
        let _ = writeln!(out, "asap_samples_total{{outcome=\"{outcome}\"}} {count}");
    }
    if let Some(push) = &metrics.push {
        push.render_gauges(&mut out);
    }
    family(
        &mut out,
        "asap_windows_total",
        "counter",
        "Refresh windows by outcome.",
    );
    for (outcome, count) in [
        ("refreshed", stats.windows_refreshed),
        ("failed", stats.windows_failed),
        ("skipped_first", stats.windows_skipped_first),
        ("skipped_expired", stats.windows_skipped_expired),
        ("already_stored", stats.windows_already_stored),
    ] {
        let _ = writeln!(out, "asap_windows_total{{outcome=\"{outcome}\"}} {count}");
    }
    family(
        &mut out,
        "asap_windows_closed_by_wall_clock_total",
        "counter",
        "Refresh windows closed by wall-clock time while no sample arrived, ahead of the samples and barriers.",
    );
    let _ = writeln!(
        out,
        "asap_windows_closed_by_wall_clock_total {}",
        stats.windows_closed_by_wall_clock
    );

    let gauge = |out: &mut String, name: &str, help: &str, value: f64| {
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
        );
    };
    gauge(
        &mut out,
        "asap_samples_queued",
        "Samples queued for the ingest shards.",
        gauges.samples_queued as f64,
    );
    gauge(
        &mut out,
        "asap_precompute_backlog_windows",
        "Refresh windows closed and not yet refreshed.",
        gauges.precompute_backlog as f64,
    );
    gauge(
        &mut out,
        "asap_persist_backlog_windows",
        "Refreshed windows not yet written to the view files.",
        gauges.persist_backlog as f64,
    );
    gauge(
        &mut out,
        "asap_persist_backlog_bytes",
        "Bytes of refreshed windows queued for the persist threads.",
        gauges.persist_backlog_bytes as f64,
    );
    let watermark_ms = metrics.watermark_ms.load(Ordering::Relaxed);
    if watermark_ms != i64::MIN {
        gauge(
            &mut out,
            "asap_watermark_lag_seconds",
            "Wall clock minus the watermark.",
            (gauges.now_ms - watermark_ms) as f64 / 1e3,
        );
    }
    let load = |value: &AtomicU64| value.load(Ordering::Relaxed) as f64;
    gauge(
        &mut out,
        "asap_raw_data_bytes",
        "Bytes of raw samples held.",
        load(&metrics.raw_data_bytes),
    );
    gauge(
        &mut out,
        "asap_raw_data_samples",
        "Raw samples held.",
        load(&metrics.raw_data_samples),
    );
    gauge(
        &mut out,
        "asap_raw_data_panes",
        "Raw-data panes held, over every metric.",
        load(&metrics.raw_data_panes),
    );
    for (runs, counts) in [
        ("query", gauges.query_raw_reads),
        ("ingestion", &*metrics.ingestion_raw_reads),
    ] {
        for (name, help, value) in [
            ("raw_reads_total", "Raw reads of the runs.", &counts.reads),
            (
                "raw_read_rows_in_time_range_total",
                "Rows of the runs' raw reads in their time ranges, before the store selected series by the Scans' label predicates.",
                &counts.rows_in_time_range,
            ),
            (
                "raw_read_rows_returned_total",
                "Rows the runs' raw reads returned, after the store selected series by the Scans' label predicates.",
                &counts.rows_returned,
            ),
        ] {
            let name = format!("asap_{runs}_{name}");
            family(&mut out, &name, "counter", help);
            let _ = writeln!(out, "{name} {}", load(value));
        }
    }
    gauge(
        &mut out,
        "asap_view_bytes",
        "Bytes of materialized view rows held.",
        gauges.view_bytes as f64,
    );
    if let Some(tier) = &gauges.view_tier {
        for (name, help, value) in [
            (
                "asap_view_cache_bytes",
                "Bytes of decoded view windows in the window cache.",
                tier.cache_bytes as f64,
            ),
            (
                "asap_view_cache_entries",
                "View windows in the window cache.",
                tier.cache_entries as f64,
            ),
            (
                "asap_view_pending_bytes",
                "Bytes of view windows committed and not yet written to the view files.",
                tier.pending_bytes as f64,
            ),
            (
                "asap_view_pinned_bytes",
                "Bytes of view windows that cannot be written, kept in memory.",
                tier.pinned_bytes as f64,
            ),
            (
                "asap_view_file_bytes",
                "Bytes of the view files (segments) held.",
                load(&metrics.view_file_bytes),
            ),
        ] {
            gauge(&mut out, name, help, value);
        }
        for (name, help, value) in [
            (
                "asap_view_cache_hits_total",
                "View window reads the window cache answered.",
                tier.cache_hits,
            ),
            (
                "asap_view_cache_misses_total",
                "View window reads the window cache did not answer.",
                tier.cache_misses,
            ),
            (
                "asap_view_cache_evictions_total",
                "View windows evicted from the window cache.",
                tier.cache_evictions,
            ),
            (
                "asap_view_cold_reads_total",
                "View windows decoded from the view files.",
                tier.cold_reads,
            ),
            (
                "asap_view_cold_read_bytes_total",
                "Bytes of the view files decoded.",
                tier.cold_read_bytes,
            ),
        ] {
            family(&mut out, name, "counter", help);
            let _ = writeln!(out, "{name} {value}");
        }
    }
    for (name, help, value) in [
        (
            "asap_view_persisted_bytes_total",
            "Bytes written to the view files.",
            load(&metrics.view_persisted_bytes),
        ),
        (
            "asap_view_sync_seconds_total",
            "Time spent syncing the view files.",
            load(&metrics.view_sync_ns) / 1e9,
        ),
        (
            "asap_view_windows_not_persisted_total",
            "View windows not written to the view files (a sketch state, or an error).",
            load(&metrics.view_windows_not_persisted),
        ),
        (
            "asap_view_segments_marked_cold_total",
            "View segments whose pages were advised cold (MADV_COLD, POSIX_FADV_DONTNEED) once a newer sealed segment of their refresh group existed.",
            load(&metrics.view_segments_marked_cold),
        ),
        (
            "asap_view_persist_over_bound_total",
            "Windows queued for the view files while the queue held more than 256 MiB (the data plane does not wait for its disk).",
            load(&metrics.view_persist_over_bound),
        ),
        (
            "asap_view_windows_loaded_total",
            "View windows loaded from the view files at startup.",
            load(&metrics.view_windows_loaded),
        ),
        (
            "asap_view_files_set_aside_total",
            "View files set aside at startup (renamed *.stale, not loaded): of another plan, refresh group, file format or executor state format. Their windows stay missing; queries over them answer NotReady until the views' retention passes.",
            load(&metrics.view_files_set_aside),
        ),
        (
            "asap_otlp_rejected_points_total",
            "OTLP data points rejected (reported in the reply's partial_success): points of sums with DELTA aggregation temporality.",
            load(&metrics.otlp_rejected_points),
        ),
    ] {
        family(&mut out, name, "counter", help);
        let _ = writeln!(out, "{name} {value}");
    }
    let seconds = |ns: &AtomicU64| ns.load(Ordering::Relaxed) as f64 / 1e9;
    for (name, help, value) in [
        (
            "asap_precompute_windows_total",
            "Refresh windows committed, by refresh group.",
            (|w: &WindowLatency| w.windows.load(Ordering::Relaxed) as f64)
                as fn(&WindowLatency) -> f64,
        ),
        (
            "asap_precompute_queue_wait_seconds_total",
            "Time from a window closing to its computation starting, by refresh group.",
            |w| w.queue_wait_ns.load(Ordering::Relaxed) as f64 / 1e9,
        ),
        (
            "asap_precompute_commit_wait_seconds_total",
            "Time from a window computed to its commit, waiting for the group's earlier windows.",
            |w| w.commit_wait_ns.load(Ordering::Relaxed) as f64 / 1e9,
        ),
        (
            "asap_window_ready_seconds_total",
            "Time from a window's end (event time) to its commit (wall clock), by refresh group.",
            |w| w.ready_ms.load(Ordering::Relaxed) as f64 / 1e3,
        ),
    ] {
        family(&mut out, name, "counter", help);
        for (group, windows) in metrics.precompute_windows.iter().enumerate() {
            let _ = writeln!(out, "{name}{{group=\"{group}\"}} {}", value(windows));
        }
    }
    family(
        &mut out,
        "asap_window_ready_seconds_max",
        "gauge",
        "The longest time from a window's end to its commit, by refresh group.",
    );
    for (group, windows) in metrics.precompute_windows.iter().enumerate() {
        let _ = writeln!(
            out,
            "asap_window_ready_seconds_max{{group=\"{group}\"}} {}",
            windows.ready_max_ms.load(Ordering::Relaxed) as f64 / 1e3
        );
    }
    family(
        &mut out,
        "asap_precompute_window_parts",
        "gauge",
        "The runs a refresh group's window is split into, by series; 1 when some node combines series.",
    );
    for (group, windows) in metrics.precompute_windows.iter().enumerate() {
        let _ = writeln!(
            out,
            "asap_precompute_window_parts{{group=\"{group}\"}} {}",
            windows.parts.load(Ordering::Relaxed)
        );
    }
    family(
        &mut out,
        "asap_precompute_busy_seconds_total",
        "counter",
        "Wall time the precompute threads spent computing windows; divided by asap_precompute_threads, the task pool's utilisation.",
    );
    let _ = writeln!(
        out,
        "asap_precompute_busy_seconds_total {}",
        seconds(&metrics.precompute_busy_ns)
    );
    gauge(
        &mut out,
        "asap_precompute_threads",
        "Threads computing refresh windows.",
        load(&metrics.precompute_threads),
    );
    let results = gauges.query_time_results;
    gauge(
        &mut out,
        "asap_query_time_result_bytes",
        "Bytes of query-time OneEvaluation results held.",
        results.bytes as f64,
    );
    gauge(
        &mut out,
        "asap_query_time_results",
        "Query-time OneEvaluation results held, computed or being computed.",
        results.results as f64,
    );
    family(
        &mut out,
        "asap_query_time_result_computes_total",
        "counter",
        "Query-time OneEvaluation results computed (misses).",
    );
    let _ = writeln!(
        out,
        "asap_query_time_result_computes_total {}",
        results.computes
    );
    family(
        &mut out,
        "asap_query_time_result_hits_total",
        "counter",
        "Reads of a query-time OneEvaluation result already computed.",
    );
    let _ = writeln!(out, "asap_query_time_result_hits_total {}", results.hits);
    if let Some(cache) = &gauges.result_cache {
        gauge(
            &mut out,
            "asap_result_cache_bytes",
            "Bytes of final query answers the result cache keeps (estimated).",
            cache.bytes as f64,
        );
        gauge(
            &mut out,
            "asap_result_cache_entries",
            "Final query answers the result cache keeps, by query and evaluation time.",
            cache.entries as f64,
        );
        for (name, help, value) in [
            (
                "asap_result_cache_hits_total",
                "Result cache lookups that found the answer.",
                cache.hits,
            ),
            (
                "asap_result_cache_misses_total",
                "Result cache lookups that found no answer.",
                cache.misses,
            ),
            (
                "asap_result_cache_evictions_total",
                "Answers the result cache dropped by age or by bytes.",
                cache.evictions,
            ),
        ] {
            family(&mut out, name, "counter", help);
            let _ = writeln!(out, "{name} {value}");
        }
    }
    if let Some(rss) = crate::resident_bytes() {
        gauge(
            &mut out,
            "process_resident_memory_bytes",
            "Resident memory of the process.",
            rss as f64,
        );
    }

    family(
        &mut out,
        "process_cpu_seconds_total",
        "counter",
        "CPU time of the process, user and system.",
    );
    let _ = writeln!(
        out,
        "process_cpu_seconds_total {}",
        crate::process_cpu_seconds()
    );

    family(
        &mut out,
        "asap_thread_cpu_seconds_total",
        "counter",
        "CPU time of the live threads, by name (trailing digits removed).",
    );
    for (thread, seconds) in thread_cpu_seconds() {
        let _ = writeln!(
            out,
            "asap_thread_cpu_seconds_total{{thread=\"{}\"}} {seconds}",
            escape(&thread)
        );
    }
    metrics.collector_states.render(&mut out);
    out
}

/// `text` as a label value.
fn escape(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Timer;

    /// The text format names each phase and query.
    #[test]
    fn renders_phases_and_queries() {
        let metrics = Metrics::new(&[(10_000, vec!["3".into(), "5".into()])]);
        metrics.append.record(Timer::start());
        let queries = [("sum(x)".to_string(), QueryMetrics::default())];
        queries[0].1.latency.observe(0.003);
        let query_raw_reads = RawReadCounts::default();
        query_raw_reads.rows_returned.store(7, Ordering::Relaxed);
        metrics
            .ingestion_raw_reads
            .rows_in_time_range
            .store(9, Ordering::Relaxed);
        let text = render_metrics(
            &metrics,
            &Gauges {
                queries: &queries,
                query_raw_reads: &query_raw_reads,
                ingestion: IngestionCounts::default(),
                samples_queued: 0,
                precompute_backlog: 2,
                persist_backlog: 0,
                persist_backlog_bytes: 0,
                view_bytes: 0,
                now_ms: 0,
                query_time_results: QueryTimeResultCounts::default(),
                result_cache: None,
                view_tier: None,
            },
        );
        assert!(
            text.contains("asap_phase_runs_total{phase=\"append\"} 1"),
            "{text}"
        );
        assert!(text.contains(
            "asap_phase_cpu_seconds_total{phase=\"precompute\",group=\"0\",window_ms=\"10000\",views=\"3,5\"} 0"
        ));
        assert!(text.contains("asap_query_latency_seconds_bucket{query=\"sum(x)\",le=\"0.005\"} 1"));
        assert!(text.contains("asap_precompute_backlog_windows 2"));
        assert!(text.contains("asap_query_raw_read_rows_returned_total 7"));
        assert!(text.contains("asap_ingestion_raw_read_rows_in_time_range_total 9"));
        assert!(text.contains("asap_thread_cpu_seconds_total{thread="));
        assert!(
            text.contains("# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total ")
        );
    }
}
