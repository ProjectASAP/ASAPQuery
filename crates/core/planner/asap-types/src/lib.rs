//! `asap-types` — shared vocabulary for the whole workspace: the contract
//! the planner, the executor, the data plane and the collector read. Every
//! planning stage depends on it.
//!
//! - [`ir`] — the unified operator IR: one operator DAG for logical
//!   and physical plans ([`ir::OperatorNode`]), arranged by IR section:
//!   [`ir::operator`] (§1 operators and their argument types),
//!   [`ir::scalar`] (§2.2 scalar expressions), [`ir::schema`] (§2.1 the
//!   per-edge schema) and [`ir::properties`] (§2.3 execution timing and
//!   the selection algebra aggregate coverage is stated in), and the flat
//!   DAG form ([`ir::flat`]).
//! - [`summary_type`] — each summary type's parameters and predefined
//!   parameter lists, the statistics read from it and its capabilities.
//! - [`accuracy`] — accuracy targets, the error metrics they are stated in,
//!   and accuracy guarantees.
//! - [`deployment_capabilities`] — what the deployment's executor can run and
//!   keep ([`deployment_capabilities::DeploymentCapabilities`]), the deployment
//!   input Stages 1–3 read.
//! - [`workload`] — the planner inputs: the query and data
//!   workloads and the parsed workload the query-language frontends produce
//!   ([`workload::parsed_workload`]).
//! - [`plan`] — Stage 3's output: the physical ASAP DAG
//!   ([`plan::physical_asap_dag`]) and the materialized views it installs,
//!   and the plan-level properties its nodes carry, which the executor and
//!   the data plane read too ([`plan::PhysicalProperties`]: timing and
//!   [`plan::Lifetime`]; [`plan::ValueSign`]).
//!
//! The planner's internal working state, the memo and the candidates one
//! planning stage hands the next, is not here: it is the `asap-memo` crate,
//! which only planner crates use.
//!
//! No execution logic lives in this crate.
pub mod accuracy;
pub mod canonical_form;
pub mod deployment_capabilities;
pub mod ir;
pub mod plan;
pub mod serde_f64;
pub mod summary_type;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub mod workload;
