//! The directory's tests as one binary: linked one per file, each carried
//! its own copy of every dependency, which outgrew CI's disk.
//! One file: `cargo test -p asap-types --test types <file>::`.

mod free_variables_capability;
mod free_variables_types;
mod multi_level_window_chains;
mod physical_asap_dag;
mod planner_vocabulary;
mod runtime_view_api;
mod schema_rebuilding;
mod structure_contract;
mod summary_merge_structure;
mod tumbling_window_chain;
mod workload_compatibility;
