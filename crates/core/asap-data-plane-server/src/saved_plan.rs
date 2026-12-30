//! The plan a server made from its workload, kept in the data directory so
//! that a restart with the same inputs installs the same plan: the server
//! discards its stored views when the plan changes.
//!
//! `plan.json` is the plan file (what `asapdb plan --out` writes);
//! `plan-inputs.json` says what it was made from.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_executor::planner::workload::PlanningWorkload;

use crate::planning::{parse_plan, plan_workload, DeploymentInputs};

const PLAN_FILE_NAME: &str = "plan.json";
const INPUTS_FILE_NAME: &str = "plan-inputs.json";

/// A workload, what it is planned with, and the data directory its plan is
/// kept in.
#[derive(Debug, Clone)]
pub struct WorkloadToPlan {
    pub workload: PlanningWorkload,
    pub planning: DeploymentInputs,
    pub data_dir: PathBuf,
}

/// What a plan is made from (`plan-inputs.json`); equal inputs reuse the
/// saved plan.
#[derive(serde::Serialize)]
struct PlanInputs<'a> {
    asapdb_version: &'a str,
    workload: &'a PlanningWorkload,
    /// With the files the `planning` settings name, read.
    planning: &'a DeploymentInputs,
}

impl WorkloadToPlan {
    fn inputs(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(PlanInputs {
            asapdb_version: env!("CARGO_PKG_VERSION"),
            workload: &self.workload,
            planning: &self.planning,
        })
    }

    /// The saved plan (a plan file's text), if it was made from this
    /// workload, these planning inputs and this version. A plan that cannot
    /// be read, or that this version does not accept, is as good as none:
    /// the caller plans again.
    pub fn saved_plan(&self) -> anyhow::Result<Option<String>> {
        // Compared as JSON values, not text: a map's keys have no fixed
        // order.
        let saved_inputs = std::fs::read_to_string(self.data_dir.join(INPUTS_FILE_NAME))
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok());
        if saved_inputs != Some(self.inputs()?) {
            return Ok(None);
        }
        let path = self.data_dir.join(PLAN_FILE_NAME);
        let plan = std::fs::read_to_string(&path)
            .map_err(anyhow::Error::from)
            .and_then(|text| Ok(parse_plan(&text).map(|_| text)?));
        match plan {
            Ok(text) => Ok(Some(text)),
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "the saved plan is not usable; planning again");
                Ok(None)
            }
        }
    }

    /// Plans the workload, saves the plan in the data directory (created if
    /// missing) and returns its text. Planning can take minutes.
    pub fn make_plan(&self) -> anyhow::Result<String> {
        // Before planning, so a directory that cannot be made fails at once.
        std::fs::create_dir_all(&self.data_dir)
            .with_context(|| format!("creating {}", self.data_dir.display()))?;
        #[cfg(feature = "test-support")]
        std::thread::sleep(std::time::Duration::from_millis(
            crate::startup::test_delay_ms("ASAP_TEST_PLANNING_DELAY_MS"),
        ));
        let (plan, _) = plan_workload(&self.workload, &self.planning)?;
        let plan = serde_json::to_string_pretty(&plan)?;
        self.save(&plan)?;
        Ok(plan)
    }

    /// Saves `plan`. The inputs are removed first and written last, so a
    /// crash in between leaves no plan beside inputs it was not made from.
    fn save(&self, plan: &str) -> anyhow::Result<()> {
        let inputs_path = self.data_dir.join(INPUTS_FILE_NAME);
        match std::fs::remove_file(&inputs_path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(error).with_context(|| format!("removing {}", inputs_path.display()));
            }
            _ => {}
        }
        let plan_path = self.data_dir.join(PLAN_FILE_NAME);
        write_durably(&self.data_dir, &plan_path, plan.as_bytes())?;
        let inputs = serde_json::to_vec_pretty(&self.inputs()?)?;
        write_durably(&self.data_dir, &inputs_path, &inputs)
    }
}

/// Writes `bytes` to `path` in `dir` through a temporary file synced
/// before it is renamed over `path`, then syncs `dir`: after a process
/// crash or a power loss, `path` holds the old bytes or the new ones.
pub(crate) fn write_durably(dir: &Path, path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let temp_path = path.with_extension("json.tmp");
    let mut temp = std::fs::File::create(&temp_path)
        .with_context(|| format!("creating {}", temp_path.display()))?;
    temp.write_all(bytes)
        .and_then(|()| temp.sync_all())
        .with_context(|| format!("writing {}", temp_path.display()))?;
    std::fs::rename(&temp_path, path)
        .with_context(|| format!("renaming {}", temp_path.display()))?;
    std::fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .with_context(|| format!("syncing {}", dir.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A saved plan is read back for equal inputs only: not for another
    /// workload, planning setting or version, nor once its file is damaged.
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
            data_dir: dir.path().join("data"),
        };
        assert_eq!(to_plan.saved_plan().unwrap(), None);
        let plan = to_plan.make_plan().unwrap();
        assert_eq!(to_plan.saved_plan().unwrap().as_ref(), Some(&plan));

        let mut other_workload = to_plan.clone();
        let queries = &mut other_workload.workload.query_workload;
        assert!(queries.repeating_queries.as_mut().unwrap().pop().is_some());
        assert_eq!(other_workload.saved_plan().unwrap(), None);
        let mut other_planning = to_plan.clone();
        other_planning.planning.ignore_accuracy_guarantees = true;
        assert_eq!(other_planning.saved_plan().unwrap(), None);

        let inputs_path = to_plan.data_dir.join(INPUTS_FILE_NAME);
        let inputs = std::fs::read_to_string(&inputs_path).unwrap();
        let version = format!("{:?}", env!("CARGO_PKG_VERSION"));
        assert!(inputs.contains(&version));
        std::fs::write(&inputs_path, inputs.replace(&version, "\"0.0.0\"")).unwrap();
        assert_eq!(to_plan.saved_plan().unwrap(), None);

        std::fs::write(&inputs_path, inputs).unwrap();
        assert!(to_plan.saved_plan().unwrap().is_some());
        std::fs::write(to_plan.data_dir.join(PLAN_FILE_NAME), "{").unwrap();
        assert_eq!(to_plan.saved_plan().unwrap(), None);
    }
}
