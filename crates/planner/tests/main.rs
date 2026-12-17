//! The directory's tests as one binary: linked one per file, each carried
//! its own copy of every dependency, which outgrew CI's disk.
//! One file: `cargo test -p asap-planner --test planner <file>::`.

mod time_series;

mod columnar_batches;
mod deployment_exclusions;
mod e2e_plan;
mod exact_only_reads;
mod holes_lift;
mod holes_readouts;
mod holes_timing;
mod metricsql_workloads;
mod reduce_aggregates;
mod runtime_install;
mod sil_holes;
mod sil_intents;
mod sil_named_choices;
mod sil_promql_free_variables;
mod sil_query_parameters;
mod sql_table_scans;
mod summary_sharing;
