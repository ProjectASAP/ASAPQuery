//! `asapdb check`: valid settings and files exit 0; anything that cannot be
//! parsed or is not valid exits 1 with the reason, and nothing is written.

mod common;
use common::{
    arg, collector_views, edit_json, exits_with, plan_file, repo, COLLECTED_WORKLOAD as WORKLOAD,
};

const WITH_OTLP: [&str; 2] = ["--set", "data_sources=[{type: otlp}]"];

/// Checks `args`, which must be refused with `expected`.
fn refused(args: &[&str], expected: &str) {
    let (_, stderr) = exits_with(1, &[&["check"], args].concat());
    assert!(
        stderr.contains(expected),
        "{args:?}: no {expected:?} in {stderr}"
    );
}

/// A configuration alone, a workload alone, and a plan with its collector
/// views are each enough, and `check` contacts no database and writes
/// nothing: a database that is down is no error.
#[test]
fn valid_files_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("asapdb.yaml");
    let data = dir.path().join("data");
    std::fs::write(
        &config,
        "storage: {data_dir: data}\n\
         existing_database: {type: prometheus, url: 'http://127.0.0.1:1',\
         \x20                   ingest_through: existing_database}\n\
         data_sources:\n\
         - {type: file, path: rows.csv, metric: m, value_column: v, timestamp_column: ts}\n",
    )
    .unwrap();
    let workload = repo(WORKLOAD);
    exits_with(0, &["check", "--config", arg(&config)]);
    exits_with(0, &["check", "--workload", arg(&workload)]);
    let plan = plan_file(dir.path(), &workload);
    let views = collector_views(&plan);
    let args = [
        "check",
        "--plan",
        arg(&plan),
        "--collector-views",
        arg(&views),
    ];
    exits_with(0, &[&args[..], &WITH_OTLP].concat());
    assert!(!data.exists());
}

/// Wrong settings are refused, naming the key, wherever they come from.
#[test]
fn wrong_settings_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("asapdb.yaml");
    for (text, expected) in [
        ("threads: {ingests: 1}", "threads: unknown field `ingests`"),
        ("threads: {ingest: many}", "threads.ingest: invalid type"),
        ("log: {level: loud}", "log.level: unknown variant `loud`"),
        ("data_sources: []", "data_sources: list at least one source"),
        (
            "existing_database: {type: prometheus}",
            "missing field `url`",
        ),
        ("listen: {http: nowhere}", "listen.http: \"nowhere\""),
        ("planning: {cost_inputs: missing.json}", "missing.json"),
        (
            "limits: {max_memory_bytes_per_run: 0}",
            "limits.max_memory_bytes_per_run: needs at least 1 byte",
        ),
        (
            "ingest: {max_queued_windows: 0}",
            "ingest.max_queued_windows: needs at least 1",
        ),
        (
            "storage: {persist_views: false, view_cache_max_bytes: 1}",
            "storage.view_cache_max_bytes: needs `storage.persist_views: true`",
        ),
        (
            "storage: {persist_views: false, view_cache_retention_period_ms: 1}",
            "storage.view_cache_retention_period_ms: needs `storage.persist_views: true`",
        ),
        (
            "storage: {persist_views: false, view_sync_interval_ms: 1}",
            "storage.view_sync_interval_ms: needs `storage.persist_views: true`",
        ),
        (
            "{storage: {persist_views: false}, threads: {persist: 1}}",
            "threads.persist: needs `storage.persist_views: true`",
        ),
        (
            "query: {result_cache: false, result_cache_max_bytes: 1}",
            "query.result_cache_max_bytes: needs `query.result_cache: true`",
        ),
        (
            "precompute: {mode: window, max_memory_bytes: 1}",
            "precompute.max_memory_bytes: needs `precompute.mode: push`",
        ),
        ("threads: [", "asapdb.yaml"),
    ] {
        std::fs::write(&config, text).unwrap();
        refused(&["--config", arg(&config)], expected);
    }
    std::fs::write(&config, "").unwrap();
    let config = ["--config", arg(&config)];
    for (set, expected) in [
        ("threads.ingests=1", "--set threads.ingests"),
        ("log.level=loud", "unknown variant `loud`"),
    ] {
        refused(&[&config[..], &["--set", set]].concat(), expected);
    }
    refused(
        &[&config[..], &["--listen", "nowhere"]].concat(),
        "listen.http",
    );
}

/// Each way `existing_database` can contradict itself, the data sources, or
/// the language of the workload or the plan is refused.
#[test]
fn an_existing_database_that_does_not_fit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = repo(WORKLOAD);
    let plan = plan_file(dir.path(), &workload);
    let from_workload = ["--workload", arg(&workload)];
    let database = |keys: &str| format!("existing_database={{url: 'http://127.0.0.1:1', {keys}}}");
    let through_asapdb = database("type: victoriametrics, ingest_through: asapdb");
    for keys in [
        "type: victoriametrics, ingest_through: asapdb, write_queue_max_bytes: 1, \
         max_concurrent_writes: 1",
        "type: prometheus, ingest_through: existing_database",
    ] {
        let set = database(keys);
        exits_with(0, &["check", "--workload", arg(&workload), "--set", &set]);
        exits_with(0, &["check", "--plan", arg(&plan), "--set", &set]);
    }
    for (keys, expected) in [
        (
            "type: prometheus",
            "existing_database.ingest_through is missing. Set it to\n  \
             asapdb             if your data sources send samples to AsapDB, which writes them to \
             the existing database\n  \
             existing_database  if the existing database already gets the samples and sends \
             AsapDB a copy",
        ),
        (
            "type: prometheus, ingest_through: asapdb",
            "supported only with type `victoriametrics`",
        ),
        (
            "type: clickhouse, ingest_through: asapdb",
            "supported only with type `victoriametrics`",
        ),
        (
            "type: victoriametrics, ingest_through: existing_database, max_concurrent_writes: 1",
            "existing_database.max_concurrent_writes: needs `ingest_through: asapdb`",
        ),
        (
            "type: victoriametrics, ingest_through: existing_database, write_queue_max_bytes: 1",
            "existing_database.write_queue_max_bytes: needs `ingest_through: asapdb`",
        ),
        (
            "type: prometheus, ingest_through: existing_database, database: d",
            "only type `clickhouse`",
        ),
        (
            "type: prometheus, ingest_through: nowhere",
            "unknown variant `nowhere`",
        ),
        (
            "type: clickhouse, ingest_through: existing_database",
            "answers SQL, and the queries of the workload are in another language",
        ),
    ] {
        let set = database(keys);
        refused(&[&from_workload[..], &["--set", &set]].concat(), expected);
    }
    for url in ["http://127.0.0.1:1/?tenant=1", "http://127.0.0.1:1#a"] {
        let set = format!(
            "existing_database={{type: prometheus, ingest_through: existing_database, url: '{url}'}}"
        );
        refused(
            &[&from_workload[..], &["--set", &set]].concat(),
            "existing_database.url: ",
        );
    }
    let clickhouse = database("type: clickhouse, ingest_through: existing_database");
    refused(
        &["--plan", arg(&plan), "--set", &clickhouse],
        "the queries of the plan are in another language",
    );
    for sources in [
        "data_sources=[{type: otlp}]",
        "data_sources=[{type: prometheus_remote_write}, {type: otlp}]",
    ] {
        refused(
            &[
                &from_workload[..],
                &["--set", &through_asapdb, "--set", sources],
            ]
            .concat(),
            "the only data source",
        );
    }

    // A SQL plan, whose file does not name its language.
    let sql = |file: &str| repo(&format!("asap-integration-tests/tests/sql/{file}"));
    let plan = dir.path().join("sql-plan.json");
    let tables = format!("planning.sql_tables={}", arg(&sql("tables.json")));
    let workload = sql("absolute-bound.json");
    let plan_args = ["--workload", arg(&workload), "--set", &tables];
    exits_with(0, &[&["plan", "-o", arg(&plan)], &plan_args[..]].concat());
    exits_with(0, &["check", "--plan", arg(&plan), "--set", &clickhouse]);
    let prometheus = database("type: prometheus, ingest_through: existing_database");
    refused(
        &["--plan", arg(&plan), "--set", &prometheus],
        "answers PromQL, and the queries of the plan",
    );
}

/// A workload and a plan that parse but are not valid are refused, and
/// so is a plan file of an earlier format, which carries no signs.
#[test]
fn an_invalid_workload_or_plan_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = dir.path().join("workload.json");
    std::fs::write(&workload, "{}").unwrap();
    refused(&["--workload", arg(&workload)], "workload.json");

    let plan = plan_file(dir.path(), &repo(WORKLOAD));
    edit_json(&plan, |plan| {
        plan["query_texts"]
            .as_array_mut()
            .unwrap()
            .push("up".into());
    });
    refused(
        &["--plan", arg(&plan)],
        "query texts do not match the DAG's 1 roots",
    );
    edit_json(&plan, |plan| plan["wire_version"] = 19.into());
    refused(
        &["--plan", arg(&plan)],
        "version 19 (expected 21): plan the workload again",
    );
}

/// Collector views need an `otlp` source and are of the plan given.
#[test]
fn collector_views_that_do_not_fit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &repo(WORKLOAD));
    let views = collector_views(&plan);
    let args = ["--plan", arg(&plan), "--collector-views", arg(&views)];
    refused(&args, "needs an `otlp` data source");
    edit_json(&views, |file| file["plan_id"] = "an earlier plan".into());
    refused(
        &[&args[..], &WITH_OTLP].concat(),
        "of another plan: it names plan an earlier plan",
    );
}
