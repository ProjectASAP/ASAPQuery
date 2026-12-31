//! The directory's tests as one binary: linked one per file, each carried
//! its own copy of every dependency, which outgrew CI's disk.
//! One file: `cargo test -p asap-planner --test planner <file>::`.

mod time_series;

mod at_start_anchors;
mod columnar_batches;
mod deployment_exclusions;
mod e2e_plan;
mod exact_only_reads;
mod free_variables_lift;
mod free_variables_readouts;
mod free_variables_timing;
mod metricsql_workloads;
mod reduce_aggregates;
mod runtime_install;
mod sil_accuracy_scope;
mod sil_free_variables;
mod sil_intents;
mod sil_named_choices;
mod sil_promql_free_variables;
mod sil_query_parameters;
mod sql_table_scans;
mod summary_sharing;
