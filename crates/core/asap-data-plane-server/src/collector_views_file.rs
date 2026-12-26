//! The collector-views file the data plane runs with (`--collector-views`),
//! saved in the view directory with the file of the collector views
//! installed before it. After a restart with other collector views,
//! collector instances that have not reloaded still send states under the
//! previous views' match keys; those keys mark the windows such states were
//! for incomplete
//! ([`asap_ingest_engine::CollectorViewOptions::previous_plan_match_keys`]).
//! [`new`] builds the file from the planner's source phase, as
//! `asapdb-cli plan` writes it.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

use anyhow::Context;
use asap_collector_contract::prometheus_labels::promoted_resource_attributes;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_planner::{
    InstallablePlan, PhysicalASAPDAG, SourceCapabilities, INSTALLABLE_PLAN_WIRE_VERSION,
};

/// The name of the installed collector-views file in the view directory.
const INSTALLED_FILE_NAME: &str = "collector-views.json";

/// The name of the previous collector-views file in the view directory.
pub const PREVIOUS_FILE_NAME: &str = "previous-collector-views.json";

/// The collector-views file of the selected `plan` for the source phase's
/// result, as `asapdb-cli plan` writes it: the source's sub-DAG `dag` and
/// its raw reads `backend_reads_raw` (`SourceAssignment`'s), the plan's
/// wire version and id, the collector's declared close delay, and the
/// resource attributes promoted to labels, normalized as the OTLP label
/// rules name them.
pub fn new(
    plan: &InstallablePlan,
    dag: PhysicalASAPDAG,
    backend_reads_raw: BTreeMap<String, bool>,
    capabilities: &SourceCapabilities,
    promote_resource_attributes: &[String],
) -> CollectorViewsFile {
    CollectorViewsFile {
        installable_plan_wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
        plan_id: plan.dag.plan_id(),
        backend_reads_raw,
        window_close_delay_ms: capabilities.window_close_delay_ms,
        promote_resource_attributes: promoted_resource_attributes(promote_resource_attributes),
        dag,
    }
}

/// The collector-views file at `path`.
pub(crate) fn read(path: &Path) -> anyhow::Result<CollectorViewsFile> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

/// The match keys of the collector views installed before `installed` in
/// `view_dir`, and whether the saved file's views differ from
/// `installed`'s; reads `view_dir`, writes nothing. `Err` when two of
/// `installed`'s views have one match key, or a saved file cannot be read.
///
/// The keys: when the saved file's views differ from `installed`'s (another
/// set of match keys), the saved file's; otherwise the previous file's; no
/// such file gives no keys.
pub(crate) fn previous_plan_match_keys(
    view_dir: &Path,
    installed: &CollectorViewsFile,
) -> anyhow::Result<PreviousMatchKeys> {
    let installed_keys = match_keys(installed, "the installed collector-views file")?;
    let installed_path = view_dir.join(INSTALLED_FILE_NAME);
    let previous_path = view_dir.join(PREVIOUS_FILE_NAME);
    let saved_keys = if installed_path.try_exists()? {
        let path = installed_path.display().to_string();
        Some(match_keys(&read(&installed_path)?, &path)?)
    } else {
        None
    };
    let saved_differs = saved_keys
        .as_ref()
        .is_some_and(|saved| !same_keys(saved, &installed_keys));
    let keys = match saved_keys {
        Some(saved) if saved_differs => saved,
        _ if previous_path.try_exists()? => {
            let path = previous_path.display().to_string();
            match_keys(&read(&previous_path)?, &path)?
        }
        _ => Vec::new(),
    };
    Ok(PreviousMatchKeys {
        keys,
        saved_differs,
    })
}

/// What [`previous_plan_match_keys`] read from a view directory.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PreviousMatchKeys {
    /// The match keys of the collector views installed before.
    pub(crate) keys: Vec<ViewMatchKey>,
    /// Whether the saved file's views differ from the ones being installed:
    /// saving then moves it to the previous file first.
    pub(crate) saved_differs: bool,
}

/// Starts the data plane through `start`, given the match keys of the
/// collector views installed before `installed`
/// ([`previous_plan_match_keys`]), and once `start` succeeds saves
/// `installed` in `view_dir` (created if missing). A start that fails
/// leaves `view_dir` as it was, so the next start gets the same keys.
///
/// Saving moves a saved file whose views differ to the previous file first;
/// a restart with the same views keeps the previous file. Only one previous
/// file is kept: after views A, then B, then C, the keys are B's, and
/// states a collector still on A sends are only rejected.
pub fn start_then_save<T>(
    view_dir: &Path,
    installed: &CollectorViewsFile,
    start: impl FnOnce(Vec<ViewMatchKey>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let previous = previous_plan_match_keys(view_dir, installed)?;
    let started = start(previous.keys)?;
    std::fs::create_dir_all(view_dir)
        .with_context(|| format!("creating {}", view_dir.display()))?;
    let installed_path = view_dir.join(INSTALLED_FILE_NAME);
    if previous.saved_differs {
        std::fs::rename(&installed_path, view_dir.join(PREVIOUS_FILE_NAME))
            .with_context(|| format!("renaming {}", installed_path.display()))?;
    }
    write_durably(
        view_dir,
        &installed_path,
        &serde_json::to_vec_pretty(installed)?,
    )?;
    Ok(started)
}

/// The match keys of `file`'s views; `what` names the file in an error.
fn match_keys(file: &CollectorViewsFile, what: &str) -> anyhow::Result<Vec<ViewMatchKey>> {
    let views = file
        .views_by_match_key()
        .map_err(anyhow::Error::msg)
        .with_context(|| format!("reading the views of {what}"))?;
    Ok(views.into_iter().map(|(key, _)| key).collect())
}

/// Whether two files' match keys are one set (each file's keys are
/// distinct).
fn same_keys(a: &[ViewMatchKey], b: &[ViewMatchKey]) -> bool {
    a.len() == b.len() && a.iter().all(|key| b.contains(key))
}

/// Writes `bytes` to `path` in `dir` through a temporary file synced
/// before it is renamed over `path`, then syncs `dir`: after a process
/// crash or a power loss, `path` holds the old bytes or the new ones.
fn write_durably(dir: &Path, path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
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

/// `flag`'s OTLP label options with collector-views `file`: the file's
/// promoted resource attributes, which the collector labels its states'
/// series by, so raw samples are labelled alike. `Err` when `flag` names
/// other attributes (in any order); none means the file's.
pub fn otlp_label_options(
    flag: asap_ingest_otlp::LabelOptions,
    file: &CollectorViewsFile,
) -> Result<asap_ingest_otlp::LabelOptions, String> {
    let promoted = &file.promote_resource_attributes;
    let named = &flag.promote_resource_attributes;
    let set = |names: &[String]| {
        names
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    if !named.is_empty() && set(named) != set(promoted) {
        return Err(format!(
            "--otlp-promote-resource-attributes {named:?} differs from the collector-views \
             file's promote_resource_attributes {promoted:?}: leave the flag out or make it equal"
        ));
    }
    Ok(asap_ingest_otlp::LabelOptions {
        promote_resource_attributes: promoted.clone(),
    })
}
