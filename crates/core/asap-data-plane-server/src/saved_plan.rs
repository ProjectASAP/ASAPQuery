//! The plan a server made from its workload, kept in the data directory so
//! that a restart with the same inputs installs the same plan: the server
//! discards its stored views when the plan changes.
//!
//! `plan.json` is the plan file (what `asapdb plan --out` writes);
//! `plan-inputs.json` says what it was made from.

use anyhow::Context;
use asap_executor::planner::workload::PlanningWorkload;
use asap_storage_engine::{plan_hash, write_durably};

use crate::data_directory::DataDirectory;
use crate::planning::{plan_workload, DeploymentInputs};

const PLAN_FILE_NAME: &str = "plan.json";
pub(crate) const INPUTS_FILE_NAME: &str = "plan-inputs.json";

/// A workload and what it is planned with.
#[derive(Debug, Clone)]
pub struct WorkloadToPlan {
    pub workload: PlanningWorkload,
    pub planning: DeploymentInputs,
}

/// The build of the server: another build may plan another way, so its plans
/// are not reused.
#[derive(Debug, Clone, Copy)]
pub struct ServerBuild {
    /// The version, with the git commit when the build knew it.
    pub version: &'static str,
    /// Whether the version names the exact sources: the build knew its commit
    /// and had no uncommitted changes. Two other builds can differ under one
    /// version, so they reuse no plan.
    pub built_from_commit: bool,
}

/// What a plan is made from (`plan-inputs.json`); equal inputs reuse the
/// saved plan.
#[derive(serde::Serialize)]
struct PlanInputs<'a> {
    asapdb_version: &'a str,
    workload: &'a PlanningWorkload,
    /// With the files the `planning` settings name, read.
    planning: &'a DeploymentInputs,
    /// The hash of the plan file, so that a plan made from other inputs is
    /// not taken for theirs.
    plan_hash: String,
}

impl WorkloadToPlan {
    /// The inputs `plan` (a plan file's text) was made from by `build`.
    fn inputs(&self, build: ServerBuild, plan: &str) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(PlanInputs {
            asapdb_version: build.version,
            workload: &self.workload,
            planning: &self.planning,
            plan_hash: format!("{:016x}", plan_hash(plan.as_bytes())),
        })
    }

    /// The plan saved in `directory` if it can be reused, or a new one, saved
    /// there: a plan file's text. Runs `before_planning` before it plans,
    /// which can take minutes.
    pub fn saved_or_new_plan(
        &self,
        directory: &DataDirectory,
        build: ServerBuild,
        before_planning: impl FnOnce(),
    ) -> anyhow::Result<String> {
        match self.saved_plan(directory, build)? {
            Some(plan) => Ok(plan),
            None => {
                before_planning();
                self.make_plan(directory, build)
            }
        }
    }

    /// The plan saved in `directory` (a plan file's text), if `build` made
    /// it from this workload and these planning inputs.
    fn saved_plan(
        &self,
        directory: &DataDirectory,
        build: ServerBuild,
    ) -> anyhow::Result<Option<String>> {
        let read = |name| std::fs::read_to_string(directory.path().join(name)).ok();
        let (Some(plan), Some(inputs)) = (read(PLAN_FILE_NAME), read(INPUTS_FILE_NAME)) else {
            return Ok(None);
        };
        // Compared as JSON values, not text: a map's keys have no fixed
        // order.
        if serde_json::from_str(&inputs).ok() != Some(self.inputs(build, &plan)?) {
            return Ok(None);
        }
        if !build.built_from_commit {
            tracing::info!(
                version = build.version,
                "not reusing the saved plan: this build has uncommitted changes or does not know \
                 its git commit, so the build that saved the plan may have planned another way"
            );
            return Ok(None);
        }
        Ok(Some(plan))
    }

    /// Plans the workload, saves the plan in `directory` as `build`'s and
    /// returns its text.
    fn make_plan(&self, directory: &DataDirectory, build: ServerBuild) -> anyhow::Result<String> {
        #[cfg(feature = "test-support")]
        crate::test_delays::sleep("ASAP_TEST_PLANNING_DELAY_MS");
        let (plan, _) = plan_workload(&self.workload, &self.planning)?;
        let plan = serde_json::to_string_pretty(&plan)?;
        // The inputs name the plan by its hash, so a crash between the two
        // writes leaves a plan that is not reused.
        let inputs = serde_json::to_vec_pretty(&self.inputs(build, &plan)?)?;
        for (name, bytes) in [
            (PLAN_FILE_NAME, plan.as_bytes()),
            (INPUTS_FILE_NAME, &inputs),
        ] {
            let path = directory.path().join(name);
            write_durably(&path, bytes).with_context(|| format!("writing {}", path.display()))?;
            #[cfg(feature = "test-support")]
            crate::test_delays::sleep("ASAP_TEST_PLAN_SAVE_DELAY_MS");
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A saved plan is read back for equal inputs only: not for another
    /// workload or planning setting, by a build of another commit, with
    /// uncommitted changes or of an unknown commit, nor once its file is
    /// damaged.
    #[test]
    fn a_saved_plan_is_reused_for_equal_inputs_only() {
        let example = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docs/examples/planner-layering-example1.json"
        );
        let dir = tempfile::tempdir().unwrap();
        let to_plan = WorkloadToPlan {
            workload: serde_json::from_str(&std::fs::read_to_string(example).unwrap()).unwrap(),
            planning: DeploymentInputs::default(),
        };
        let directory = DataDirectory::open(&dir.path().join("data")).unwrap();
        let build = ServerBuild {
            version: "0.1.0 (aaaaaaaaaaaa)",
            built_from_commit: true,
        };
        assert_eq!(to_plan.saved_plan(&directory, build).unwrap(), None);
        let plan = to_plan.make_plan(&directory, build).unwrap();
        assert_eq!(
            to_plan.saved_plan(&directory, build).unwrap().as_ref(),
            Some(&plan)
        );

        let mut other_workload = to_plan.clone();
        let queries = &mut other_workload.workload.query_workload;
        assert!(queries.repeating_queries.as_mut().unwrap().pop().is_some());
        assert_eq!(other_workload.saved_plan(&directory, build).unwrap(), None);
        let mut other_planning = to_plan.clone();
        other_planning.planning.ignore_accuracy_guarantees = true;
        assert_eq!(other_planning.saved_plan(&directory, build).unwrap(), None);

        let other_commit = ServerBuild {
            version: "0.1.0 (bbbbbbbbbbbb)",
            ..build
        };
        assert_eq!(to_plan.saved_plan(&directory, other_commit).unwrap(), None);
        for version in ["0.1.0 (aaaaaaaaaaaa, uncommitted changes)", "0.1.0"] {
            let unnamed = ServerBuild {
                version,
                built_from_commit: false,
            };
            to_plan.make_plan(&directory, unnamed).unwrap();
            assert_eq!(to_plan.saved_plan(&directory, unnamed).unwrap(), None);
            assert_eq!(to_plan.saved_plan(&directory, build).unwrap(), None);
        }

        // Another workload's plan beside these inputs.
        to_plan.make_plan(&directory, build).unwrap();
        let other = other_workload.workload.clone();
        let (other, _) = plan_workload(&other, &to_plan.planning).unwrap();
        let other = serde_json::to_string_pretty(&other).unwrap();
        std::fs::write(directory.path().join(PLAN_FILE_NAME), other).unwrap();
        assert_eq!(to_plan.saved_plan(&directory, build).unwrap(), None);

        to_plan.make_plan(&directory, build).unwrap();
        assert!(to_plan.saved_plan(&directory, build).unwrap().is_some());
        std::fs::write(directory.path().join(PLAN_FILE_NAME), "{").unwrap();
        assert_eq!(to_plan.saved_plan(&directory, build).unwrap(), None);
    }
}
