//! The directory's tests as one binary: linked one per file, each carried
//! its own copy of every dependency, which outgrew CI's disk.
//! One file: `cargo test -p asap-executor --test executor <file>::`.

mod common;

mod blocking_resources;
mod capability_consistency;
mod counter_merge_counterexamples;
mod current_series_heap;
mod current_timestamp;
mod deployment;
mod deployment_computation;
mod exact_state_columns;
mod hydra_cms_execution;
mod kernel_golden;
mod kernel_state_round_trip;
mod keyed_summary_row_weight;
mod layering;
mod mergeability_consistency;
mod multi_level_window_chains;
mod node_ids;
mod parallel_aggregates;
mod physical_dag;
mod physical_semantics;
mod plan_properties;
mod planspace_series_identity_heap;
mod precompute_population;
mod promql_binary;
mod promql_values;
mod quantile_sketch_nan;
mod raw_scan;
mod sql_relational_operators;
mod state_column_updater;
mod stored_tumbling_window_memory_limit;
mod streamed_copies;
mod summary_projection;
mod text_extremum_memory;
mod thread_safety;
mod time_series_window;
mod tumbling_window_chain;
mod univmon_execution;
